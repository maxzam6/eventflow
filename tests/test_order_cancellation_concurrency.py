import json
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from threading import Event
from time import monotonic, sleep

import pytest
from django.utils import timezone
from rest_framework.test import APIClient

from inventory import services, tasks
from inventory.models import ReservationExpiryIntent
from inventory.relation_checks import epoch_ms
from orders import release_intents, services as order_services
from orders.models import OrderReleaseIntent
from test_inventory import disable_broker_publish, inventory_redis_snapshot, redis_db
from test_order_cancellation import _assert_expired, _separate_connection
from test_order_cancellation_api import (
    _assert_cancelled,
    _assert_dispatching,
    _assert_response,
    _post_cancel,
    _recover_interrupted_cancellation,
    checkout,
    client,
)
from test_release_intents import _set_test_deadline


pytestmark = pytest.mark.django_db(transaction=True)


def _session_client(client):
    worker_client = APIClient()
    worker_client.cookies = deepcopy(client.cookies)
    return worker_client


def _redis_ms(redis):
    seconds, micros = redis.time()
    return seconds * 1000 + micros // 1000


def _wait_until_due(redis, deadline_ms):
    until = monotonic() + 8
    while monotonic() < until:
        if _redis_ms(redis) >= deadline_ms and epoch_ms(timezone.now()) >= deadline_ms:
            return
        sleep(0.02)
    pytest.fail("Both the Redis and Beat clocks must reach the test deadline")


def test_concurrent_http_cancellations_share_intent_and_report_pending(client, checkout, monkeypatch):
    engine, _, order = checkout
    dispatch_committed = Event()
    resume_release = Event()
    lock_order = release_intents._lock_order
    release = services.Inventory.release
    release_calls = []

    def pause_after_dispatch(order_id, using, **kwargs):
        if OrderReleaseIntent.objects.using(using).filter(order_id=order_id, status="DISPATCHING").exists():
            dispatch_committed.set()
            assert resume_release.wait(10)
        return lock_order(order_id, using, **kwargs)

    def count_release(*args, **kwargs):
        release_calls.append(kwargs["operation_id"])
        return release(*args, **kwargs)

    monkeypatch.setattr(release_intents, "_lock_order", pause_after_dispatch)
    monkeypatch.setattr(services.Inventory, "release", count_release)
    first_client, second_client = _session_client(client), _session_client(client)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(_separate_connection, lambda: _post_cancel(first_client, order))
        try:
            assert dispatch_committed.wait(10)
            second = pool.submit(_separate_connection, lambda: _post_cancel(second_client, order))
            second_pid, pending = second.result(8)
            intent = _assert_dispatching(engine, order, stock_credited=False)
            _assert_response(pending, 202, {
                "code": "ORDER_TRANSITION_PENDING", "order_id": str(order.pk), "operation_id": str(intent.pk),
            })
            assert release_calls == []
        finally:
            resume_release.set()
        first_pid, completed = first.result(10)

    print("Concurrent cancellation HTTP responses:", json.dumps([
        {"request": "first", "status": completed.status_code, "body": completed.json()},
        {"request": "concurrent retry", "status": pending.status_code, "body": pending.json()},
    ]))
    assert first_pid != second_pid
    assert completed.status_code == 200 and completed["Cache-Control"] == "private, no-store"
    body = completed.json()
    assert (body["code"], body["order"]["status"], body["order"]["order_id"], body["operation_id"]) == (
        "CANCELLED", "CANCELLED", str(order.pk), str(intent.pk),
    )
    assert release_calls == [intent.pk]
    _assert_cancelled(engine, order, intent)
    assert not ReservationExpiryIntent.objects.filter(reservation_id=order.reservation_id).exists()


@pytest.mark.parametrize("schedule", ["cancel-first", "beat-first", "cross-deadline"])
def test_http_cancel_and_beat_compete_for_one_terminal_transition(
    client, checkout, redis_db, monkeypatch, schedule,
):
    engine, _, order = checkout
    beat_first = schedule == "beat-first"
    deadline = _set_test_deadline(engine, order, redis_db, offset_ms=-1_000 if beat_first else 2_500)
    owner_at_redis = Event()
    other_attempting = Event()
    release = services.Inventory.release
    expire = services.Inventory.expire
    release_receipts = []
    expiry_receipts = []

    def wait_for_competitor():
        owner_at_redis.set()
        assert other_attempting.wait(10)

    def release_with_barrier(*args, **kwargs):
        if schedule == "cross-deadline":
            assert _redis_ms(redis_db) < deadline
            wait_for_competitor()
        receipt = release(*args, **kwargs)
        release_receipts.append(receipt)
        if schedule == "cancel-first":
            wait_for_competitor()
        return receipt

    def expire_with_barrier(*args, **kwargs):
        receipt = expire(*args, **kwargs)
        expiry_receipts.append(receipt)
        if beat_first:
            wait_for_competitor()
        return receipt

    monkeypatch.setattr(services.Inventory, "release", release_with_barrier)
    monkeypatch.setattr(services.Inventory, "expire", expire_with_barrier)

    if beat_first:
        lock_order = order_services._lock_order

        def cancel_claim(*args, **kwargs):
            other_attempting.set()
            return lock_order(*args, **kwargs)

        monkeypatch.setattr(order_services, "_lock_order", cancel_claim)
    else:
        expire_candidate = tasks.expire_reservation

        def beat_claim(*args, **kwargs):
            other_attempting.set()
            return expire_candidate(*args, **kwargs)

        monkeypatch.setattr(tasks, "expire_reservation", beat_claim)

    worker_client = _session_client(client)

    def cancel():
        if beat_first:
            assert owner_at_redis.wait(10)
        return _post_cancel(worker_client, order)

    def beat():
        if not beat_first:
            assert owner_at_redis.wait(10)
            _wait_until_due(redis_db, deadline)
        return tasks.expire_due_reservations()

    with ThreadPoolExecutor(max_workers=2) as pool:
        cancellation = pool.submit(_separate_connection, cancel)
        scan = pool.submit(_separate_connection, beat)
        cancel_pid, response = cancellation.result(15)
        beat_pid, scanned = scan.result(15)

    print(f"{schedule}: HTTP {response.status_code} {response.json()['code']}, Beat scanned {scanned}")
    assert cancel_pid != beat_pid
    assert scanned == 1
    if schedule == "cancel-first":
        intent = OrderReleaseIntent.objects.get(order=order)
        assert response.status_code == 200 and response["Cache-Control"] == "private, no-store"
        assert (response.json()["code"], response.json()["operation_id"]) == ("CANCELLED", str(intent.pk))
        assert len(release_receipts) == 1 and release_receipts[0]["release_decision_at_ms"] < deadline
        assert expiry_receipts == []
        assert not ReservationExpiryIntent.objects.filter(reservation_id=order.reservation_id).exists()
        _assert_cancelled(engine, order, intent)
        return

    operation_id = None
    if beat_first:
        assert release_receipts == []
        assert not OrderReleaseIntent.objects.filter(order=order).exists()
    else:
        assert len(release_receipts) == 1 and release_receipts[0]["status"] == "DEADLINE_PASSED"
        assert release_receipts[0]["now_ms"] >= deadline
        intent = OrderReleaseIntent.objects.get(order=order)
        assert (intent.status, intent.rejection_reason) == ("REJECTED", "DEADLINE_PASSED")
        operation_id = str(intent.pk)

    expired = {"code": "ORDER_EXPIRED", "order_id": str(order.pk), "operation_id": operation_id}
    if schedule == "cross-deadline" and response.status_code == 503:
        _assert_response(response, 503, {"code": "INVENTORY_RECOVERY_REQUIRED"})
    else:
        _assert_response(response, 409, expired)
    assert len(expiry_receipts) == 1 and expiry_receipts[0]["status"] == "EXPIRED"
    _assert_expired(engine, order)
    after = inventory_redis_snapshot(redis_db)
    _assert_response(_post_cancel(client, order), 409, expired)
    assert inventory_redis_snapshot(redis_db) == after


def test_lost_http_response_after_commit_replays_without_releasing_again(client, checkout, redis_db, monkeypatch):
    engine, _, order = checkout
    handler = client.handler
    lost_response = []

    def drop_after_django_returns(environ):
        response = handler(environ)
        assert response.status_code == 200 and response["Cache-Control"] == "private, no-store"
        lost_response.append(json.loads(response.content))
        raise ConnectionResetError("Cancel response lost before reaching the client")

    with monkeypatch.context() as patch:
        patch.setattr(client, "handler", drop_after_django_returns)
        with pytest.raises(ConnectionResetError, match="Cancel response lost"):
            _post_cancel(client, order)

    intent = OrderReleaseIntent.objects.get(order=order)
    _assert_cancelled(engine, order, intent)
    assert len(lost_response) == 1 and lost_response[0]["operation_id"] == str(intent.pk)
    before = inventory_redis_snapshot(redis_db)

    def unexpected_release(*args, **kwargs):
        pytest.fail("Retry after a lost HTTP response must not release again")

    monkeypatch.setattr(services.Inventory, "release", unexpected_release)
    _assert_response(_post_cancel(client, order), 200, lost_response[0])
    _assert_cancelled(engine, order, intent)
    assert inventory_redis_snapshot(redis_db) == before


@pytest.mark.parametrize("stock_credited", [False, True], ids=["before-redis", "after-redis"])
def test_interrupted_dispatch_recovers_and_http_retry_uses_original_intent(
    client, checkout, redis_db, monkeypatch, stock_credited,
):
    engine, _, order = checkout
    release = services.Inventory.release

    def stop_dispatch(*args, **kwargs):
        intent = OrderReleaseIntent.objects.get(order=order)
        assert intent.status == "DISPATCHING" and intent.pk == kwargs["operation_id"]
        if stock_credited:
            assert release(*args, **kwargs)["status"] == "RELEASED"
        raise SystemExit("Interrupted cancellation worker")

    with monkeypatch.context() as patch:
        patch.setattr(services.Inventory, "release", stop_dispatch)
        with pytest.raises(SystemExit, match="Interrupted cancellation worker"):
            _post_cancel(client, order)

    intent = _assert_dispatching(engine, order, stock_credited=stock_credited)

    def unexpected_release(*args, **kwargs):
        pytest.fail("HTTP retry must not release again after an interrupted dispatch")

    monkeypatch.setattr(services.Inventory, "release", unexpected_release)
    _recover_interrupted_cancellation(client, engine, order, intent, redis_db, monkeypatch, stock_credited=stock_credited)
