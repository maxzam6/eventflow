import base64
import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier
from uuid import uuid4

import pytest
from django.db import DatabaseError, IntegrityError, connection, connections, transaction
from django.db.models import QuerySet
from django.db.models.functions import Now
from kombu.exceptions import OperationalError
from redis import Redis
from redis.exceptions import TimeoutError as RedisTimeoutError

from eventflow.celery import app
from payments import dispatcher
from payments.models import PaymentAttempt, PaymentDispatchOutbox, PaymentDispatchOutboxStatus as Status
from payments.services import create_payment_attempt_with_outbox
from payments.tasks import scan_payment_outbox
from test_inventory import disable_broker_publish, redis_db
from test_payment_attempts import _create_order, order


pytestmark = pytest.mark.django_db(transaction=True)
DUE = timedelta(seconds=1)


@pytest.fixture
def enabled_dispatch(settings):
    settings.PAYMENT_OUTBOX_DISPATCH_ENABLED = True
    settings.PAYMENT_OUTBOX_BATCH_SIZE = 10
    settings.PAYMENT_OUTBOX_LEASE_SECONDS = 120
    settings.PAYMENT_OUTBOX_SOCKET_TIMEOUT_SECONDS = 3
    settings.PAYMENT_OUTBOX_RETRY_BASE_SECONDS = 5
    settings.PAYMENT_OUTBOX_RETRY_MAX_SECONDS = 20


@pytest.fixture
def broker(settings, monkeypatch):
    queue = f"payment_execution_test_{uuid4().hex}"
    monkeypatch.setattr(dispatcher, "PAYMENT_EXECUTION_QUEUE", queue)
    with Redis.from_url(settings.CELERY_BROKER_URL) as redis:
        redis.ping()
        try:
            yield redis, queue
        finally:
            redis.delete(queue, f"_kombu.binding.{queue}")


@pytest.fixture
def outbox(order):
    return _create_outbox(order)


def _create_outbox(order):
    attempt = create_payment_attempt_with_outbox(order_id=order.pk, attempt_number=1, provider="test-provider")
    return PaymentDispatchOutbox.objects.get(payment_attempt=attempt)


def _update(outbox, **values):
    return PaymentDispatchOutbox.objects.filter(pk=outbox.pk).update(**values)


def _claim(limit=1):
    return dispatcher._claim_batch(limit=limit, lease_seconds=120, using="default")


def _expire(outbox):
    assert _update(outbox, publish_lease_until=Now() - DUE) == 1


def _broker_messages(broker):
    redis, queue = broker
    return [json.loads(value) for value in redis.lrange(queue, 0, -1)]


def _assert_messages(broker, *attempt_ids):
    messages = _broker_messages(broker)
    assert len(messages) == len(attempt_ids)
    for message, attempt_id in zip(reversed(messages), attempt_ids, strict=True):
        assert message["headers"]["task"] == "payments.execute_payment_attempt"
        args, kwargs, _ = json.loads(base64.b64decode(message["body"]))
        assert args == [str(attempt_id)] and kwargs == {}
    assert len({message["headers"]["id"] for message in messages}) == len(messages)


def _db_pid():
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_backend_pid()")
        return cursor.fetchone()[0]


def test_creates_attempt_with_due_outbox_and_locked_terms(order, outbox):
    attempt = outbox.payment_attempt
    assert (attempt.order_id, attempt.reservation_id) == (order.pk, order.reservation_id)
    assert (attempt.amount, attempt.currency) == (order.amount, order.currency)
    assert attempt.status == "DISPATCHING"
    assert outbox.status == Status.PENDING
    assert PaymentDispatchOutbox.objects.filter(pk=outbox.pk, next_attempt_at__lte=Now()).exists()


def test_outbox_insert_failure_rolls_back_attempt(order, monkeypatch):
    create = QuerySet.create

    def violate_outbox_constraint(queryset, **kwargs):
        if queryset.model is PaymentDispatchOutbox:
            kwargs["status"] = Status.PUBLISHED
        return create(queryset, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(QuerySet, "create", violate_outbox_constraint)
        with pytest.raises(IntegrityError) as error:
            _create_outbox(order)
    assert error.value.__cause__.diag.constraint_name == "payment_outbox_published_at"
    assert not PaymentAttempt.objects.filter(order=order).exists()
    assert not PaymentDispatchOutbox.objects.exists()
    assert _create_outbox(order).payment_attempt.order_id == order.pk


def test_attempt_insert_failure_leaves_only_original_pair(order, outbox):
    with pytest.raises(IntegrityError) as error:
        _create_outbox(order)
    assert error.value.__cause__.diag.constraint_name == "payment_attempt_prior_failed"
    assert list(PaymentAttempt.objects.values_list("pk", flat=True)) == [outbox.payment_attempt_id]
    assert list(PaymentDispatchOutbox.objects.values_list("pk", flat=True)) == [outbox.pk]


@pytest.mark.parametrize("enable", [False, True])
def test_beat_registration_and_queue_are_safe_at_startup(enable):
    source = """
from eventflow.celery import app

app.loader.import_default_modules()
from payments.dispatcher import PAYMENT_EXECUTION_QUEUE, PAYMENT_EXECUTION_TASK

schedule = app.conf.beat_schedule
assert ('scan-payment-outbox' in schedule) == ENABLED
if ENABLED:
    assert schedule['scan-payment-outbox']['task'] == 'payments.tasks.scan_payment_outbox'
assert 'expire-due-reservations' in schedule
assert 'scan-inventory-initializations' in schedule
assert 'payments.tasks.scan_payment_outbox' in app.tasks
assert PAYMENT_EXECUTION_TASK not in app.tasks
assert PAYMENT_EXECUTION_QUEUE not in app.amqp.queues.consume_from
""".replace("ENABLED", repr(enable))
    subprocess.run(
        [sys.executable, "-c", source],
        env={**os.environ, "PAYMENT_OUTBOX_DISPATCH_ENABLED": str(int(enable))},
        check=True, timeout=15,
    )


def test_disabled_scan_neither_claims_nor_sends(outbox, settings, broker):
    settings.PAYMENT_OUTBOX_DISPATCH_ENABLED = False
    assert scan_payment_outbox() == {"claimed": 0, "published": 0, "failed": 0, "stale": 0}
    outbox.refresh_from_db()
    assert outbox.status == Status.PENDING and outbox.publish_attempts == 0
    _assert_messages(broker)


def test_dispatch_refuses_an_open_transaction(outbox, enabled_dispatch, broker):
    with transaction.atomic(), pytest.raises(RuntimeError, match="autocommit"):
        scan_payment_outbox()
    outbox.refresh_from_db()
    assert outbox.status == Status.PENDING and outbox.publish_attempts == 0
    _assert_messages(broker)


def test_publishes_to_redis_after_claim_transaction_commits(outbox, enabled_dispatch, broker, monkeypatch):
    previous = outbox.updated_at
    publisher = dispatcher._publish
    dispatch_pid = _db_pid()

    def inspect_from_second_connection():
        try:
            with transaction.atomic():
                row = PaymentDispatchOutbox.objects.select_for_update(nowait=True).get(pk=outbox.pk)
                return _db_pid(), row
        finally:
            connections.close_all()

    def publish(attempt_id):
        assert connection.get_autocommit() and not connection.in_atomic_block
        with ThreadPoolExecutor(max_workers=1) as executor:
            pid, claimed = executor.submit(inspect_from_second_connection).result(10)
        assert pid != dispatch_pid
        assert claimed.status == Status.PUBLISHING and claimed.publish_attempts == 1
        assert claimed.publish_lease_token is not None and claimed.publish_lease_until > claimed.updated_at > previous
        return publisher(attempt_id)

    monkeypatch.setattr(dispatcher, "_publish", publish)
    assert scan_payment_outbox() == {"claimed": 1, "published": 1, "failed": 0, "stale": 0}
    outbox.refresh_from_db()
    assert outbox.status == Status.PUBLISHED and outbox.publish_attempts == 1
    assert outbox.published_at == outbox.updated_at > previous
    assert outbox.last_error == ""
    assert outbox.publish_lease_until is None and outbox.publish_lease_token is None
    assert broker[1] not in app.amqp.queues.consume_from
    _assert_messages(broker, outbox.payment_attempt_id)


def test_batches_prioritize_expired_leases_and_skip_future_rows(
    outbox, enabled_dispatch, broker, settings,
):
    settings.PAYMENT_OUTBOX_BATCH_SIZE = 2
    expired = _create_outbox(_create_order("dispatch-expired"))
    waiting = _create_outbox(_create_order("dispatch-future"))
    active = _create_outbox(_create_order("dispatch-active"))
    extra = _create_outbox(_create_order("dispatch-extra"))
    lease_fields = {"status": Status.PUBLISHING, "publish_attempts": 1, "publish_lease_token": uuid4()}
    _update(expired, **lease_fields, publish_lease_until=Now() - DUE)
    _update(active, **lease_fields, publish_lease_until=Now() + timedelta(hours=1))
    _update(waiting, next_attempt_at=Now() + timedelta(hours=1))
    _update(outbox, next_attempt_at=Now() - timedelta(hours=1))

    assert scan_payment_outbox() == {"claimed": 2, "published": 2, "failed": 0, "stale": 0}
    _assert_messages(broker, expired.payment_attempt_id, outbox.payment_attempt_id)
    for row, status, attempts in [
        (expired, Status.PUBLISHED, 2), (outbox, Status.PUBLISHED, 1), (waiting, Status.PENDING, 0),
        (active, Status.PUBLISHING, 1), (extra, Status.PENDING, 0),
    ]:
        row.refresh_from_db()
        assert (row.status, row.publish_attempts) == (status, attempts)


def test_two_independent_dispatchers_can_only_claim_one_outbox(outbox):
    start = Barrier(2, timeout=10)

    def claim_in_thread():
        try:
            pid = _db_pid()
            start.wait()
            return pid, _claim()
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(claim_in_thread)
        second = executor.submit(claim_in_thread)
        pid1, claims1 = first.result(10)
        pid2, claims2 = second.result(10)
    assert pid1 != pid2
    assert sorted([len(claims1), len(claims2)]) == [0, 1]
    claim, = claims1 + claims2
    outbox.refresh_from_db()
    assert outbox.pk == claim.outbox_id
    assert outbox.publish_lease_token == claim.token
    assert outbox.publish_attempts == 1


def test_skip_locked_claims_next_eligible_outbox_without_waiting(outbox):
    available = _create_outbox(_create_order("dispatch-unlocked"))
    _update(outbox, next_attempt_at=Now() - timedelta(hours=1))

    def claim_in_thread():
        try:
            return _db_pid(), _claim()
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=1) as executor:
        with transaction.atomic():
            pid = _db_pid()
            PaymentDispatchOutbox.objects.select_for_update().get(pk=outbox.pk)
            claimant_pid, claims = executor.submit(claim_in_thread).result(5)
    assert claimant_pid != pid
    assert [claim.outbox_id for claim in claims] == [available.pk]
    outbox.refresh_from_db()
    assert outbox.status == Status.PENDING and outbox.publish_attempts == 0


def test_unreachable_redis_retries_with_safe_classification(outbox, enabled_dispatch, broker, monkeypatch):
    monkeypatch.setitem(app.conf, "broker_write_url", "redis://:test-secret@127.0.0.1:1/0")
    assert scan_payment_outbox() == {"claimed": 1, "published": 0, "failed": 1, "stale": 0}
    outbox.refresh_from_db()
    assert outbox.status == Status.PENDING
    assert outbox.last_error == "BROKER_UNAVAILABLE" and outbox.publish_attempts == 1
    assert outbox.next_attempt_at > outbox.updated_at
    assert outbox.publish_lease_until is None and outbox.publish_lease_token is None
    _assert_messages(broker)


def test_publish_failure_backs_off_and_preserves_last_success(outbox, enabled_dispatch, broker, monkeypatch):
    assert scan_payment_outbox()["published"] == 1
    outbox.refresh_from_db()
    last_success = outbox.published_at
    previous = outbox.updated_at

    def fail(_):
        raise ValueError("redis://:test-secret@broker/0 with provider credentials")

    jitter_windows = []

    def upper_delay(lower, upper):
        jitter_windows.append((lower, upper))
        return upper

    monkeypatch.setattr(dispatcher, "_publish", fail)
    monkeypatch.setattr(dispatcher, "uniform", upper_delay)
    for attempts, delay in [(2, 10), (3, 20), (4, 20), (2_000_001, 20)]:
        _update(outbox, status=Status.PENDING, next_attempt_at=Now() - DUE, publish_attempts=attempts - 1)
        assert scan_payment_outbox()["failed"] == 1
        outbox.refresh_from_db()
        assert outbox.status == Status.PENDING and outbox.last_error == "PUBLISH_ERROR"
        assert outbox.publish_attempts == attempts and outbox.published_at == last_success
        assert outbox.updated_at > previous
        assert outbox.next_attempt_at - outbox.updated_at == timedelta(seconds=delay)
        assert outbox.publish_lease_until is None and outbox.publish_lease_token is None
        previous = outbox.updated_at
        assert scan_payment_outbox()["claimed"] == 0
    assert jitter_windows == [(5, 10), (10, 20), (10, 20), (10, 20)]
    _assert_messages(broker, outbox.payment_attempt_id)


def test_wrapped_timeout_after_acceptance_retries_the_same_attempt(outbox, enabled_dispatch, broker, monkeypatch):
    publisher = dispatcher._publish

    def lose_reply(attempt_id):
        publisher(attempt_id)
        raise OperationalError("private connection URL") from RedisTimeoutError("private broker response")

    with monkeypatch.context() as patch:
        patch.setattr(dispatcher, "_publish", lose_reply)
        assert scan_payment_outbox()["failed"] == 1
    outbox.refresh_from_db()
    assert outbox.status == Status.PENDING and outbox.last_error == "PUBLISH_TIMEOUT"
    assert outbox.published_at is None
    _assert_messages(broker, outbox.payment_attempt_id)

    _update(outbox, next_attempt_at=Now() - DUE)
    assert scan_payment_outbox()["published"] == 1
    outbox.refresh_from_db()
    assert outbox.status == Status.PUBLISHED and outbox.publish_attempts == 2
    assert outbox.last_error == ""
    _assert_messages(broker, outbox.payment_attempt_id, outbox.payment_attempt_id)


def test_database_error_after_publication_leaves_recoverable_lease(outbox, enabled_dispatch, broker):
    def fail_publish_update(execute, sql, params, many, context):
        if sql.startswith('UPDATE "payments_paymentdispatchoutbox"') and Status.PUBLISHED in params:
            return execute("SELECT 1 / 0", None, False, context)
        return execute(sql, params, many, context)

    with connection.execute_wrapper(fail_publish_update), pytest.raises(DatabaseError) as error:
        scan_payment_outbox()
    assert error.value.__cause__.sqlstate == "22012"
    outbox.refresh_from_db()
    assert outbox.status == Status.PUBLISHING
    assert outbox.publish_lease_token and outbox.publish_attempts == 1
    assert outbox.published_at is None
    _assert_messages(broker, outbox.payment_attempt_id)

    _expire(outbox)
    assert scan_payment_outbox()["published"] == 1
    outbox.refresh_from_db()
    assert outbox.status == Status.PUBLISHED and outbox.publish_attempts == 2
    _assert_messages(broker, outbox.payment_attempt_id, outbox.payment_attempt_id)


@pytest.mark.parametrize("already_published", [False, True])
def test_dispatcher_interruption_leaves_lease_for_later_recovery(
    outbox, enabled_dispatch, broker, monkeypatch, already_published,
):
    class DispatcherStopped(BaseException):
        pass

    publisher = dispatcher._publish

    def stop(attempt_id):
        if already_published:
            publisher(attempt_id)
        raise DispatcherStopped

    with monkeypatch.context() as patch:
        patch.setattr(dispatcher, "_publish", stop)
        with pytest.raises(DispatcherStopped):
            scan_payment_outbox()
    outbox.refresh_from_db()
    assert outbox.status == Status.PUBLISHING and outbox.publish_lease_token
    assert outbox.publish_attempts == 1 and outbox.published_at is None
    sent = [outbox.payment_attempt_id] if already_published else []
    _assert_messages(broker, *sent)
    assert scan_payment_outbox()["claimed"] == 0
    _expire(outbox)
    assert scan_payment_outbox()["published"] == 1
    outbox.refresh_from_db()
    assert outbox.status == Status.PUBLISHED and outbox.publish_attempts == 2
    _assert_messages(broker, *sent, outbox.payment_attempt_id)


@pytest.mark.parametrize("late_success", [False, True])
def test_stale_dispatcher_cannot_finalize_a_replaced_lease(
    outbox, enabled_dispatch, broker, monkeypatch, late_success,
):
    publisher = dispatcher._publish
    replacement = None

    def reclaim_in_thread():
        try:
            _expire(outbox)
            new_claim, = _claim()
            return new_claim
        finally:
            connections.close_all()

    def delayed_publish(attempt_id):
        nonlocal replacement
        outbox.refresh_from_db()
        old_token = outbox.publish_lease_token
        with ThreadPoolExecutor(max_workers=1) as executor:
            replacement = executor.submit(reclaim_in_thread).result(10)
        assert replacement.token != old_token and replacement.attempts == 2
        if late_success:
            publisher(attempt_id)
        else:
            raise TimeoutError("expired publisher")

    monkeypatch.setattr(dispatcher, "_publish", delayed_publish)
    assert scan_payment_outbox() == {"claimed": 1, "published": 0, "failed": 0, "stale": 1}
    outbox.refresh_from_db()
    assert outbox.status == Status.PUBLISHING and outbox.publish_lease_token == replacement.token
    assert outbox.publish_attempts == 2 and outbox.published_at is None and outbox.last_error == ""
    _assert_messages(broker, *([outbox.payment_attempt_id] if late_success else []))


def test_batch_skips_claim_that_expires_before_its_publish(outbox, enabled_dispatch, broker, monkeypatch):
    later = _create_outbox(_create_order("dispatch-later-in-batch"))
    _update(outbox, next_attempt_at=Now() - timedelta(hours=1))
    publisher = dispatcher._publish

    def publish_and_expire_other(attempt_id):
        publisher(attempt_id)
        _expire(later)

    with monkeypatch.context() as patch:
        patch.setattr(dispatcher, "_publish", publish_and_expire_other)
        assert scan_payment_outbox() == {"claimed": 2, "published": 1, "failed": 0, "stale": 1}
    _assert_messages(broker, outbox.payment_attempt_id)
    assert scan_payment_outbox()["published"] == 1
    _assert_messages(broker, outbox.payment_attempt_id, later.payment_attempt_id)
