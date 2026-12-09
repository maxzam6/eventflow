import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event
from uuid import uuid4

from psycopg import sql
from redis import Redis
from redis.exceptions import AuthenticationError

import pytest
from django.contrib.auth import get_user_model
from django.core.management import call_command
from django.db import DatabaseError, IntegrityError, OperationalError, connection, transaction

from inventory import services as inventory
from inventory.models import InventoryControl, InventoryM2Gate, InventoryRequest, Reservation
from inventory.reservation_service import expire_reservation, release_reservation, submit_purchase_request
from orders.models import OrderStatus
from orders.services import OrderCancellationDenied, cancel_order, create_order
from payments import execution, m2
from payments.models import (
    PaymentAttempt, PaymentAttemptStatus, PaymentCaptureObservation, PaymentCollectionEvidence,
    PaymentReceiptVerification, PaymentSuccessIntent,
)
from payments.provider_emulator import PROVIDER
from payments.services import create_payment_attempt_with_outbox
from purchases.services import create_initial_purchase
from test_purchase_requests import admit, create_event, create_ticket, redis_stores
from eventflow.celery import app
from payments.management.commands.configure_payment_worker import FUNCTIONS
from test_payment_execution import _account, _capture_count, _expire_lease, _pg_call, _race, _wait, simulator
from test_release_intents import make_due


pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def cohort(settings, simulator, redis_stores):
    with connection.cursor() as cursor:
        cursor.execute("SELECT session_user")
        role, = cursor.fetchone()
    generation = uuid4()
    settings.TICKET_PRICE_CURRENCY = "USD"
    settings.PAYMENT_M2_LOCAL_CLOCK_BUDGET = m2.LocalClockBudget(1_000_000, 1_000_000)
    settings.PAYMENT_M2_LOCAL = True
    settings.PAYMENT_M2_GENERATION = str(generation)
    gate = InventoryM2Gate.objects.create(
        generation=generation, accepting=True, writer_role=role, payment_role=role, verifier_role=role,
        redis_writer=redis_stores.execute_command("ACL", "WHOAMI"), rollout_digest="1" * 64,
    )
    _account("merchant-a")
    execution.set_dispatch_gate(True)
    return gate


def _checkout(name):
    event = create_event(name)
    ticket = create_ticket(event)
    buyer = get_user_model().objects.create_user(username=name)
    _, _, token = admit(event, buyer)
    request_id = uuid4()
    hold = submit_purchase_request(
        request_id, event_slug=event.slug, user_id=buyer.pk, ticket_type_id=ticket.pk, quantity=2, token=token,
    )
    purchase, _ = create_initial_purchase(
        hold["reservation_id"], user_id=buyer.pk, idempotency_key=uuid4(), target_currency="USD",
    )
    order, _ = create_order(purchase.pk, user_id=buyer.pk)
    attempt = create_payment_attempt_with_outbox(order_id=order.pk, attempt_number=1, provider=PROVIDER)
    return ticket, buyer, request_id, attempt


@pytest.fixture
def m2_sale(cohort):
    return _checkout("m2-sale")


def test_inventory_request_is_the_immutable_cohort_anchor(m2_sale, cohort):
    _, _, request_id, attempt = m2_sale
    assert InventoryRequest.objects.get(pk=request_id).writer_generation == cohort.generation
    assert attempt.payment_protocol == attempt.order.payment_protocol == attempt.reservation.payment_protocol == "M2"
    with pytest.raises(IntegrityError), transaction.atomic():
        InventoryRequest.objects.filter(pk=request_id).update(payment_protocol=None, writer_generation=None)
    cohort.accepting = False
    cohort.save(update_fields=["accepting"])
    _, _, legacy_id, legacy = _checkout("m2-gate-closed")
    assert InventoryRequest.objects.get(pk=legacy_id).payment_protocol is None
    assert legacy.payment_protocol is None


def test_m2_observation_and_prepare_commit_independently(m2_sale, simulator):
    _, _, _, attempt = m2_sale
    assert execution.execute(attempt.pk) == "M2_CAPTURE_RECORDED"
    observed = PaymentCaptureObservation.objects.get(payment_attempt=attempt)
    assert observed.amount == attempt.amount and observed.currency == attempt.currency
    assert observed.provider_account_id is not None
    attempt.refresh_from_db()
    assert attempt.status == PaymentAttemptStatus.DISPATCHING
    assert not PaymentSuccessIntent.objects.exists()
    assert _capture_count(simulator[0]) == 1
    assert m2.prepare(attempt.pk) == "prepared"
    assert m2.prepare(attempt.pk) == "prepared"
    intent = PaymentSuccessIntent.objects.get(payment_attempt=attempt)
    assert intent.status == "PREPARED" and intent.operation_id is None
    assert PaymentCollectionEvidence.objects.get().observation_id == observed.pk
    attempt.refresh_from_db()
    assert attempt.status == PaymentAttemptStatus.SUCCEEDED
    assert attempt.order.status == OrderStatus.PENDING_PAYMENT
    assert attempt.reservation.status == Reservation.Status.HELD



def test_authorization_is_committed_before_any_consumption(m2_sale, redis_stores):
    from inventory.services import Inventory

    ticket, _, _, attempt = m2_sale
    assert execution.execute(attempt.pk) == "M2_CAPTURE_RECORDED"
    assert m2.prepare(attempt.pk) == "prepared"
    intent = PaymentSuccessIntent.objects.get(payment_attempt=attempt)
    assert m2.authorize(intent.pk) == "authorized"
    intent.refresh_from_db()
    assert intent.status == "DISPATCHING" and intent.operation_id and intent.authorizing_xid
    assert Inventory(ticket.pk).inspect_hold(attempt.reservation_id)["status"] == "HELD"
    assert Inventory(ticket.pk).available() == 4



def test_emulator_capture_reaches_paid_without_another_stock_debit(m2_sale, simulator):
    from inventory.services import Inventory
    from payments.models import PaymentReceiptVerification

    ticket, _, _, attempt = m2_sale
    assert execution.execute(attempt.pk) == "M2_CAPTURE_RECORDED"
    assert m2.prepare(attempt.pk) == "prepared"
    intent = PaymentSuccessIntent.objects.get(payment_attempt=attempt)
    assert m2.coordinate(intent.pk) == "APPLIED"
    intent.refresh_from_db()
    attempt.refresh_from_db()
    assert intent.status == "APPLIED" and intent.guard_cleared_at and intent.applied_receipt_id == intent.operation_id
    assert PaymentReceiptVerification.objects.get().source == "REDIS_EXECUTION"
    assert attempt.order.status == OrderStatus.PAID and attempt.order.paid_at
    assert attempt.reservation.status == Reservation.Status.CONSUMED
    live = Inventory(ticket.pk).inspect_hold(attempt.reservation_id)
    assert live["status"] == "CONSUMED" and "consume_guard_operation_id" not in live and "expiry_score" not in live
    assert Inventory(ticket.pk).available() == 4
    assert m2.coordinate(intent.pk) == "APPLIED"
    assert _capture_count(simulator[0]) == PaymentReceiptVerification.objects.count() == 1



def _prepared(sale):
    _, _, _, attempt = sale
    assert execution.execute(attempt.pk) == "M2_CAPTURE_RECORDED"
    assert m2.prepare(attempt.pk) == "prepared"
    return PaymentSuccessIntent.objects.get(payment_attempt=attempt)


def _assert_paid_once(sale, simulator, intent):
    ticket, _, _, attempt = sale
    intent.refresh_from_db()
    attempt.refresh_from_db()
    assert intent.status == "APPLIED" and intent.guard_cleared_at
    assert attempt.status == PaymentAttemptStatus.SUCCEEDED and attempt.succeeded_at
    assert attempt.order.status == OrderStatus.PAID and attempt.order.paid_at
    assert attempt.reservation.status == Reservation.Status.CONSUMED
    receipt = PaymentReceiptVerification.objects.get(pk=intent.operation_id)
    live = inventory.Inventory(ticket.pk).inspect_hold(attempt.reservation_id)
    assert live["consume_receipt"] == receipt.payload and "expiry_score" not in live
    assert "consume_guard_operation_id" not in live and inventory.Inventory(ticket.pk).available() == 4
    assert _capture_count(simulator[0]) == 1 and PaymentAttempt.objects.count() == 1


def _assert_unconfirmed(sale, *, redis_state):
    ticket, _, _, attempt = sale
    attempt.refresh_from_db()
    assert attempt.order.status == OrderStatus.PENDING_PAYMENT and attempt.order.paid_at is None
    assert attempt.reservation.status == Reservation.Status.HELD
    assert not PaymentReceiptVerification.objects.exists()
    engine = inventory.Inventory(ticket.pk)
    assert engine.inspect_hold(attempt.reservation_id)["status"] == redis_state
    assert engine.available() == 4


@pytest.mark.parametrize("stage", ["T0", "T1"])
def test_exit_after_durable_stage_and_scan_recovers(m2_sale, simulator, settings, stage):
    attempt = m2_sale[3]
    source = """
import os, sys, django
django.setup()
from inventory import services
from payments import execution, m2
services.PREFIX = sys.argv[1]
outcome = execution.execute(sys.argv[3])
assert outcome == 'M2_CAPTURE_RECORDED', outcome
if sys.argv[2] == 'T1':
    assert m2.prepare(sys.argv[3]) == 'prepared'
os._exit(73)
"""
    result = subprocess.run(
        [sys.executable, "-c", source, inventory.PREFIX, stage, str(attempt.pk)],
        env={**os.environ, "POSTGRES_DB": str(connection.settings_dict["NAME"]), "PAYMENT_M2_LOCAL": "1",
             "PAYMENT_M2_GENERATION": settings.PAYMENT_M2_GENERATION, "PAYMENT_EMULATOR_ENABLED": "1",
             "PAYMENT_EMULATOR_PORT": str(settings.PAYMENT_EMULATOR_PORT), "PAYMENT_EMULATOR_ACCOUNT": "merchant-a"},
        timeout=15,
    )
    assert result.returncode == 73
    assert PaymentCaptureObservation.objects.filter(payment_attempt=attempt).count() == 1
    assert PaymentSuccessIntent.objects.filter(payment_attempt=attempt).exists() == (stage == "T1")
    _assert_unconfirmed(m2_sale, redis_state="HELD")
    assert m2.scan()["applied"] == 1
    _assert_paid_once(m2_sale, simulator, PaymentSuccessIntent.objects.get(payment_attempt=attempt))


def test_t2_commit_survives_unavailable_redis_and_repairs_intact_hold(m2_sale, simulator, monkeypatch):
    intent = _prepared(m2_sale)

    def no_redis(*args, **kwargs):
        raise inventory.InventoryUnavailable("synthetic Redis outage after T2")

    with monkeypatch.context() as patch:
        patch.setattr(inventory.Inventory, "consume", no_redis)
        with pytest.raises(inventory.InventoryUnavailable):
            m2.coordinate(intent.pk)
    intent.refresh_from_db()
    assert intent.status == "DISPATCHING" and intent.operation_id
    original = intent.operation_id
    _assert_unconfirmed(m2_sale, redis_state="HELD")
    assert m2.scan()["applied"] == 1
    _assert_paid_once(m2_sale, simulator, intent)
    assert intent.operation_id == original
    assert not InventoryControl.objects.filter(pk=1, writes_paused=True).exists()


@pytest.mark.parametrize("boundary", ["T3 reply", "T4 connection", "T4 guard clear"])
def test_recovery_reuses_uuid_after_t3_t4_fault(m2_sale, simulator, monkeypatch, boundary):
    intent = _prepared(m2_sale)
    consume = inventory.Inventory.consume
    apply = m2._apply_online

    def lose_reply(engine, *args, **kwargs):
        assert consume(engine, *args, **kwargs)["status"] == "CONSUMED"
        raise inventory.InventoryUnavailable("synthetic lost consume reply")

    def lose_connection(*args):
        assert apply(*args)
        connection.close()
        raise OperationalError("synthetic connection loss before commit")

    def lose_clear(*args, **kwargs):
        raise inventory.InventoryUnavailable("synthetic unavailable guard cleanup")

    with monkeypatch.context() as patch:
        if boundary == "T3 reply":
            patch.setattr(inventory.Inventory, "consume", lose_reply)
        elif boundary == "T4 connection":
            patch.setattr(m2, "_apply_online", lose_connection)
        else:
            patch.setattr(inventory.Inventory, "clear_consume_guard", lose_clear)
        with pytest.raises((inventory.InventoryUnavailable, OperationalError)):
            m2.coordinate(intent.pk)
    intent.refresh_from_db()
    assert intent.operation_id is not None
    original = intent.operation_id
    live = inventory.Inventory(m2_sale[0].pk).inspect_hold(m2_sale[3].reservation_id)
    assert live["consume_guard_operation_id"] == str(original)
    if boundary == "T4 guard clear":
        assert intent.status == "APPLIED" and intent.applied_receipt_id == original and not intent.guard_cleared_at
    else:
        assert intent.status == "DISPATCHING"
        _assert_unconfirmed(m2_sale, redis_state="CONSUMED")
    assert m2.scan()["applied"] == 1
    _assert_paid_once(m2_sale, simulator, intent)
    assert intent.operation_id == original and m2.scan()["applied"] == 0


def test_two_database_connections_resume_the_same_intent(m2_sale, simulator):
    intent = _prepared(m2_sale)
    assert m2.authorize(intent.pk) == "authorized"
    totals = _race(m2.scan)
    assert sum(result["applied"] for result in totals) >= 1
    _assert_paid_once(m2_sale, simulator, intent)
    assert PaymentReceiptVerification.objects.count() == 1


@pytest.mark.parametrize("competing", ["cancel", "expire", "release"])
def test_committed_authorization_blocks_concurrent_inventory_writers(m2_sale, simulator, monkeypatch, competing):
    intent = _prepared(m2_sale)
    ticket, buyer, _, attempt = m2_sale
    locked, resume = Event(), Event()
    sample = m2._sample_clock

    def pause(*args, **kwargs):
        locked.set()
        assert resume.wait(8)
        return sample(*args, **kwargs)

    def compete():
        if competing == "cancel":
            with pytest.raises(OrderCancellationDenied):
                cancel_order(attempt.order_id, buyer.pk)
            return "CONSUME_RECOVERY_REQUIRED"
        if competing == "release":
            return release_reservation(attempt.reservation_id)
        return expire_reservation(attempt.reservation_id)

    with monkeypatch.context() as patch, ThreadPoolExecutor(max_workers=2) as pool:
        patch.setattr(m2, "_sample_clock", pause)
        authorization = pool.submit(_pg_call, lambda: m2.authorize(intent.pk))
        try:
            assert locked.wait(5)
            other = pool.submit(_pg_call, compete)
        finally:
            resume.set()
        assert authorization.result(10) == "authorized"
        assert other.result(10) == "CONSUME_RECOVERY_REQUIRED"
    assert inventory.Inventory(ticket.pk).available() == 4
    assert m2.scan()["applied"] == 1
    _assert_paid_once(m2_sale, simulator, intent)


def test_expiry_wins_before_t2_without_losing_capture(m2_sale, simulator, settings):
    intent = _prepared(m2_sale)
    ticket, _, _, attempt = m2_sale
    with inventory.redis_client(settings.INVENTORY_REDIS_URL, 3, decode_responses=True) as redis:
        make_due(inventory.Inventory(ticket.pk), attempt.order, redis)
    with ThreadPoolExecutor(max_workers=1) as pool:
        assert pool.submit(_pg_call, lambda: expire_reservation(attempt.reservation_id)).result(5) == "EXPIRED"
    assert m2.coordinate(intent.pk) == "COMPENSATION_REQUIRED"
    attempt.refresh_from_db()
    intent.refresh_from_db()
    assert attempt.status == PaymentAttemptStatus.SUCCEEDED and attempt.order.status == OrderStatus.RECONCILING
    assert attempt.reservation.status == Reservation.Status.EXPIRED and intent.operation_id is None
    assert inventory.Inventory(ticket.pk).available() == 6 and _capture_count(simulator[0]) == 1
    assert not PaymentReceiptVerification.objects.exists()


def test_different_operation_and_partial_receipt_do_not_mark_paid(m2_sale, simulator, settings, monkeypatch):
    intent = _prepared(m2_sale)
    assert m2.authorize(intent.pk) == "authorized"
    intent.refresh_from_db()
    engine = inventory.Inventory(m2_sale[0].pk)
    with monkeypatch.context() as patch:
        patch.setattr(m2, "_apply_online", lambda *args: (_ for _ in ()).throw(OperationalError("synthetic exit")))
        assert m2.repair_guard(intent.pk)
        with pytest.raises(OperationalError):
            m2.coordinate(intent.pk)
    assert engine.consume(intent.reservation_id, uuid4(), intent.authorization)["status"] == "CONSUME_QUARANTINED"
    assert engine.release(intent.reservation_id)["status"] == "CONSUME_QUARANTINED"
    with inventory.redis_client(settings.INVENTORY_REDIS_URL, 3, decode_responses=True) as redis:
        # Preserve a realistic incomplete projection while dropping its terminal index update.
        redis.zadd(engine.keys[2], {str(intent.reservation_id): intent.authorization["expires_at_ms"]})
    assert m2.scan()["frozen"] == 1
    intent.refresh_from_db()
    assert intent.status == "DISPATCHING" and intent.freeze_reason == "receipt_conflict"
    _assert_unconfirmed(m2_sale, redis_state="CONSUMED")
    assert _capture_count(simulator[0]) == 1


def test_historical_pending_unknown_and_paid_keep_legacy_protocol(cohort, simulator):
    cohort.accepting = False
    cohort.save(update_fields=["accepting"])
    pending = _checkout("old-pending")[3]
    assert execution.execute(pending.pk) == "EMULATOR_CAPTURED"
    ghost = _checkout("old-unknown")[3]
    token = execution._claim(ghost.pk, "default")
    from payments.provider_emulator import encode_amount
    assert execution._authorize(ghost, token, encode_amount(ghost.amount, ghost.currency), "default")
    ghost.refresh_from_db()
    provider_id = simulator[1].create_payment(execution._terms(ghost))
    assert execution._finish(ghost.pk, token, "default", outcome="EMULATOR_UNCERTAIN") == "EMULATOR_UNCERTAIN"
    _expire_lease(ghost)
    assert execution._finish(ghost.pk, token, "default", observed_id=provider_id) == "stale"
    settled = _checkout("old-paid")[3]
    settled.order.__class__.objects.filter(pk=settled.order_id).update(status=OrderStatus.PAID)
    Reservation.objects.filter(pk=settled.reservation_id).update(status=Reservation.Status.CONSUMED)
    assert m2.scan()["prepared"] == 0 and not PaymentSuccessIntent.objects.exists()
    pending.refresh_from_db()
    ghost.refresh_from_db()
    settled.refresh_from_db()
    assert pending.status == PaymentAttemptStatus.PENDING and ghost.status == PaymentAttemptStatus.UNKNOWN
    assert settled.order.status == OrderStatus.PAID and settled.reservation.status == Reservation.Status.CONSUMED
    assert not PaymentAttempt.objects.exclude(payment_protocol=None).exists()



@pytest.fixture
def native_m2(settings, simulator):
    redis_port = os.environ.get("EVENTFLOW_M2_TEST_REDIS_PORT")
    if redis_port != "56485":
        pytest.fail("The M2 role regression requires the isolated local ACL Redis")
    suffix = uuid4().hex[:10]
    names = {name: f"m2_{name}_{suffix}" for name in ("writer", "worker", "verifier", "powner", "vowner", "old")}
    passwords = {key: uuid4().hex for key in names}
    grants = {}
    host_url = f"redis://127.0.0.1:{redis_port}/0"
    original = Redis.from_url(host_url, decode_responses=True)
    admin_name, writer_name, admin_key, writer_key = f"admin_{suffix}", f"writer_{suffix}", uuid4().hex, uuid4().hex
    original.execute_command("ACL", "SETUSER", admin_name, "on", ">" + admin_key, "allkeys", "allchannels", "+@all")
    original.execute_command("ACL", "SETUSER", writer_name, "on", ">" + writer_key, "allkeys", "allchannels", "+@all", "-@admin", "+acl|whoami")
    admin_url = f"redis://{admin_name}:{admin_key}@127.0.0.1:{redis_port}/0"
    writer_url = f"redis://{writer_name}:{writer_key}@127.0.0.1:{redis_port}/0"
    admin = Redis.from_url(admin_url, decode_responses=True)
    assert admin.ping()
    original.close()
    admin.execute_command("ACL", "SETUSER", "default", "off")
    admin.execute_command("CLIENT", "KILL", "USER", "default")
    function_owner = sql.Identifier(connection.settings_dict["USER"])
    try:
        with connection.cursor() as cursor:
            for kind, name in names.items():
                ident = sql.Identifier(name)
                if kind.endswith("owner"):
                    cursor.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(ident))
                else:
                    cursor.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(ident, sql.Literal(passwords[kind])))
            sale_writer = sql.Identifier(names["writer"])
            cursor.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(sale_writer))
            cursor.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {}").format(sale_writer))
            cursor.execute(sql.SQL("GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO {}").format(sale_writer))
            cursor.execute(sql.SQL(
                "GRANT INSERT, UPDATE ON auth_user, events_event, inventory_tickettype, inventory_inventoryinitialization, "
                "inventory_inventoryrequest, inventory_reservation, purchases_purchaserequest, orders_order TO {}"
            ).format(sale_writer))
            cursor.execute(sql.SQL("GRANT INSERT ON payments_paymentattempt, payments_paymentdispatchoutbox TO {}").format(sale_writer))
            cursor.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(sql.Identifier(names["old"])))
            cursor.execute(sql.SQL("GRANT SELECT, UPDATE (status) ON inventory_inventoryrequest TO {}").format(
                sql.Identifier(names["old"]),
            ))

        generation = uuid4()
        settings.TICKET_PRICE_CURRENCY = "USD"
        settings.PAYMENT_M2_LOCAL_CLOCK_BUDGET = m2.LocalClockBudget(1_000_000, 1_000_000)
        settings.PAYMENT_M2_LOCAL = True
        settings.PAYMENT_M2_GENERATION = str(generation)
        settings.PAYMENT_M2_REDIS_ADMIN_URL = admin_url
        settings.INVENTORY_REDIS_URL = writer_url
        _account("merchant-a")
        execution.set_dispatch_gate(True)
        call_command("configure_payment_worker", names["worker"], names["powner"])
        call_command(
            "configure_payment_m2", writer=names["writer"], payment_worker=names["worker"],
            verifier=names["verifier"], function_owner=names["vowner"],
            redis_writer=writer_name, rollout_sha256="3" * 64,
        )
        yield names, passwords
    finally:
        with connection.cursor() as cursor:
            cursor.execute("RESET SESSION AUTHORIZATION")
            for signature in (*FUNCTIONS, "public.payments_m2_check_ledger()", "public.payments_apply_m2_online(uuid, jsonb)"):
                cursor.execute(sql.SQL("ALTER FUNCTION " + signature + " OWNER TO {}").format(function_owner))
            for name in names.values():
                cursor.execute(sql.SQL("DROP OWNED BY {}").format(sql.Identifier(name)))
                cursor.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(name)))
        keys = list(admin.scan_iter(match=f"{inventory.PREFIX}:*"))
        if keys:
            admin.delete(*keys)
        admin.execute_command("ACL", "SETUSER", "default", "on")
        admin.execute_command("ACL", "DELUSER", writer_name, admin_name)
        admin.close()


@contextmanager
def _native_worker(kind, names, passwords, settings, tmp_path):
    source = """
import sys, django
django.setup()
from django.conf import settings
from eventflow.celery import app
from inventory import services
from payments.m2 import LocalClockBudget
services.PREFIX = sys.argv[1]
settings.PAYMENT_M2_LOCAL_CLOCK_BUDGET = LocalClockBudget(1_000_000, 1_000_000)
app.worker_main(["worker", "--pool=solo", "--loglevel=INFO", "--without-gossip", "--without-mingle", "-Q", sys.argv[2]])
"""
    log = tmp_path / f"{kind}.log"
    with log.open("wb") as stream:
        worker = subprocess.Popen(
            [sys.executable, "-c", source, inventory.PREFIX,
             "payment_execution" if kind == "worker" else "payment_fulfillment"],
            env={**os.environ, "POSTGRES_DB": str(connection.settings_dict["NAME"]),
                 "POSTGRES_USER": names[kind], "POSTGRES_PASSWORD": passwords[kind],
                 "PAYMENT_M2_LOCAL": "1", "PAYMENT_M2_GENERATION": settings.PAYMENT_M2_GENERATION,
                 "PAYMENT_WORKER_DB_ROLE": names["worker"], "PAYMENT_EMULATOR_ENABLED": "1",
                 "PAYMENT_EMULATOR_PORT": str(settings.PAYMENT_EMULATOR_PORT), "PAYMENT_EMULATOR_ACCOUNT": "merchant-a",
                 "INVENTORY_REDIS_URL": settings.INVENTORY_REDIS_URL},
            stdout=stream, stderr=subprocess.STDOUT,
        )
        try:
            _wait(lambda: worker.poll() is not None or "ready." in log.read_text(), "Worker startup")
            assert worker.poll() is None, log.read_text()
            yield
        finally:
            if worker.poll() is None:
                worker.terminate()
                try:
                    worker.wait(8)
                except subprocess.TimeoutExpired:
                    worker.kill()
                    worker.wait(3)
            print(log.read_text())


def test_native_rollout_fences_old_login_and_real_workers_complete_m2(native_m2, simulator, settings, redis_stores, tmp_path):
    names, passwords = native_m2
    with connection.cursor() as cursor:
        cursor.execute(sql.SQL("SET SESSION AUTHORIZATION {}").format(sql.Identifier(names["writer"])))
    try:
        sale = _checkout("real-m2")
    finally:
        with connection.cursor() as cursor:
            cursor.execute("RESET SESSION AUTHORIZATION")
    _, _, request_id, attempt = sale

    with _native_worker("worker", names, passwords, settings, tmp_path):
        with _native_worker("verifier", names, passwords, settings, tmp_path):
            # A queued legacy deployment can resume while both new workers are online.
            with Redis.from_url("redis://127.0.0.1:56485/0") as old_redis:
                with pytest.raises(AuthenticationError):
                    old_redis.ping()
            with connection.cursor() as cursor:
                cursor.execute(sql.SQL("SET SESSION AUTHORIZATION {}").format(sql.Identifier(names["old"])))
                try:
                    with pytest.raises(DatabaseError) as denied, transaction.atomic():
                        cursor.execute("UPDATE inventory_inventoryrequest SET status=status WHERE request_id=%s", [request_id])
                    assert denied.value.__cause__.sqlstate == "42501"
                finally:
                    cursor.execute("RESET SESSION AUTHORIZATION")

            app.send_task("payments.execute_payment_attempt", args=[str(attempt.pk)], queue="payment_execution")
            _wait(lambda: PaymentCaptureObservation.objects.filter(payment_attempt=attempt).exists(), "Runtime capture")
            app.send_task("payments.tasks.scan_payment_fulfillment", queue="payment_fulfillment")
            _wait(lambda: PaymentSuccessIntent.objects.filter(payment_attempt=attempt, guard_cleared_at__isnull=False).exists(),
                  "Independent fulfilment verifier")
    _assert_paid_once(sale, simulator, PaymentSuccessIntent.objects.get(payment_attempt=attempt))



def test_missing_clock_policy_leaves_t2_unissued(m2_sale, settings):
    intent = _prepared(m2_sale)
    settings.PAYMENT_M2_LOCAL_CLOCK_BUDGET = None
    assert m2.coordinate(intent.pk) == "clock_unavailable"
    intent.refresh_from_db()
    assert intent.status == "PREPARED" and intent.operation_id is None
    _assert_unconfirmed(m2_sale, redis_state="HELD")


def test_t2_rollback_never_reaches_redis_consume(m2_sale, monkeypatch):
    intent = _prepared(m2_sale)
    save = PaymentSuccessIntent.save

    def abort_after_write(instance, *args, **kwargs):
        result = save(instance, *args, **kwargs)
        if instance.status == "DISPATCHING":
            raise OperationalError("synthetic interruption before authorization commit")
        return result

    monkeypatch.setattr(PaymentSuccessIntent, "save", abort_after_write)
    with pytest.raises(OperationalError):
        m2.coordinate(intent.pk)
    intent.refresh_from_db()
    assert intent.status == "PREPARED" and intent.operation_id is None
    _assert_unconfirmed(m2_sale, redis_state="HELD")


def test_partial_inventory_loss_freezes_without_a_rebuild(m2_sale, settings):
    intent = _prepared(m2_sale)
    assert m2.authorize(intent.pk) == "authorized"
    intent.refresh_from_db()
    engine = inventory.Inventory(m2_sale[0].pk)
    with inventory.redis_client(settings.INVENTORY_REDIS_URL, 3, decode_responses=True) as redis:
        redis.zrem(engine.keys[2], str(intent.reservation_id))
    assert m2.scan()["frozen"] == 1
    intent.refresh_from_db()
    assert intent.status == "DISPATCHING" and intent.freeze_reason
    _assert_unconfirmed(m2_sale, redis_state="HELD")
    assert release_reservation(intent.reservation_id) == "CONSUME_RECOVERY_REQUIRED"


def test_database_rejects_unverified_paid_and_consumed(m2_sale):
    attempt = m2_sale[3]
    for update in (
        lambda: attempt.order.__class__.objects.filter(pk=attempt.order_id).update(status=OrderStatus.PAID),
        lambda: Reservation.objects.filter(pk=attempt.reservation_id).update(status=Reservation.Status.CONSUMED),
    ):
        with pytest.raises(IntegrityError) as error, transaction.atomic():
            update()
        assert error.value.__cause__.diag.constraint_name == "payment_m2_ledger"
    _assert_unconfirmed(m2_sale, redis_state="HELD")



def test_deadline_equality_keeps_paid_capture_without_fulfillment(m2_sale, monkeypatch):
    intent = _prepared(m2_sale)
    original = m2._sample_clock

    def at_cutoff(engine, reservation, using, budget):
        live, timing = original(engine, reservation, using, budget)
        assert timing is not None
        live["now_ms"] = m2.epoch_ms(intent.order.expires_at)
        return live, timing

    monkeypatch.setattr(m2, "_sample_clock", at_cutoff)
    assert m2.coordinate(intent.pk) == "COMPENSATION_REQUIRED"
    intent.refresh_from_db()
    assert intent.operation_id is None and intent.payment_attempt.status == PaymentAttemptStatus.SUCCEEDED
    _assert_unconfirmed(m2_sale, redis_state="HELD")
