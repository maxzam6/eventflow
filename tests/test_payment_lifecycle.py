from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from queue import Queue
from threading import Event
from time import monotonic, sleep
from uuid import uuid4

import pytest
from django.db import IntegrityError, connection, connections, transaction
from django.db.migrations.executor import MigrationExecutor
from django.db.models.functions import Now

from inventory.coordination import InventoryPaused, inventory_transaction
from inventory.models import InventoryControl, Reservation, ReservationExpiryIntent
from inventory.recovery import RecoveryError, rebuild_inventory
from inventory.reservation_service import expire_reservation
from inventory.services import Inventory
from orders import services as orders
from orders.models import Order, OrderReleaseIntent, OrderStatus
from orders.release_intents import ReleaseIntentConflict, record_release_intent
from payments import services as payments
from payments.models import PaymentAttempt, PaymentDispatchOutbox
from purchases.services import revise_purchase
from test_inventory import disable_broker_publish, inventory_redis_snapshot, redis_db
from test_payment_attempts import _guard_definitions, _insert_attempt_sql, _terminal_times, order
from test_release_intents import make_due


pytestmark = pytest.mark.django_db(transaction=True)
NONFAILED = ["DISPATCHING", "PENDING", "UNKNOWN", "SUCCEEDED"]


def _pay(order, number=1):
    return payments.create_payment_attempt_with_outbox(order_id=order.pk, attempt_number=number, provider="test-provider")


def _raw(order, number=1):
    return _insert_attempt_sql(order, "DISPATCHING", attempt_number=number)


def _advance(attempt, status):
    if status != "DISPATCHING":
        PaymentAttempt.objects.filter(pk=attempt.pk).update(status=status, **_terminal_times(status, Now()))


def _deny_raw(order, constraint, number=1):
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        _raw(order, number)
    assert error.value.__cause__.sqlstate == "23514"
    assert error.value.__cause__.diag.constraint_name == constraint


def _deny_payment(order, code, constraint, number=1):
    with pytest.raises(payments.PaymentAttemptDenied) as error:
        _pay(order, number)
    assert error.value.code == code
    _deny_raw(order, constraint, number)


def _revision(order):
    revision, _ = revise_purchase(
        order.purchase_request_id, user_id=order.reservation.user_id, idempotency_key=uuid4(),
    )
    return revision


def _replace(order, revision):
    return orders.create_order(revision.pk, user_id=order.reservation.user_id)[0]


@pytest.mark.parametrize("status", ["CANCELLED", "EXPIRED", "SUPERSEDED", "RECONCILING", "PAID", "PENDING_PAYMENT"])
def test_rejects_ineligible_order_via_service_and_sql(order, status):
    paid_at = Now() if status in ("PENDING_PAYMENT", "PAID") else None
    Order.objects.filter(pk=order.pk).update(status=status, paid_at=paid_at)
    _deny_payment(order, "ORDER_NOT_PAYABLE", "payment_attempt_order_ineligible")
    assert not PaymentAttempt.objects.exists()
    assert not PaymentDispatchOutbox.objects.exists()


@pytest.mark.parametrize("status", ["RELEASED", "EXPIRED", "CONSUMED"])
def test_rejects_nonheld_reservation_via_service_and_sql(order, status):
    Reservation.objects.filter(pk=order.reservation_id).update(status=status)
    _deny_payment(order, "RESERVATION_NOT_HELD", "payment_attempt_reservation_not_held")
    assert not PaymentAttempt.objects.exists()
    assert not PaymentDispatchOutbox.objects.exists()


@pytest.mark.parametrize("closed", ["order", "reservation"])
def test_payment_deadlines_leave_inventory_alone(order, redis_db, closed):
    before = inventory_redis_snapshot(redis_db)
    if closed == "order":
        Order.objects.filter(pk=order.pk).update(
            created_at=Now() - timedelta(minutes=2), expires_at=Now() - timedelta(minutes=1),
        )
        _deny_payment(order, "ORDER_PAYMENT_DEADLINE_PASSED", "payment_attempt_order_deadline")
    else:
        Reservation.objects.filter(pk=order.reservation_id).update(expires_at=Now() - timedelta(minutes=1))
        _deny_payment(order, "RESERVATION_DEADLINE_PASSED", "payment_attempt_reservation_deadline")
    order.refresh_from_db()
    assert order.status == OrderStatus.PENDING_PAYMENT
    assert order.reservation.status == Reservation.Status.HELD
    assert inventory_redis_snapshot(redis_db) == before
    assert not PaymentAttempt.objects.exists()


@pytest.mark.parametrize("status", OrderReleaseIntent.Status.values)
def test_any_release_intent_blocks_payment(order, status):
    OrderReleaseIntent.objects.create(operation_id=uuid4(), order=order, status=status)
    _deny_payment(order, "ORDER_RELEASE_EXISTS", "payment_attempt_order_release")
    assert not PaymentAttempt.objects.exists()


def test_inflight_expiry_blocks_payment_before_reservation_confirmation(order):
    ReservationExpiryIntent.objects.create(reservation_id=order.reservation_id)
    _deny_payment(order, "RESERVATION_EXPIRY_PENDING", "payment_attempt_expiry_dispatching")
    assert not PaymentAttempt.objects.exists()


def test_payment_respects_committed_inventory_pause_even_via_sql(order):
    InventoryControl.objects.update_or_create(pk=1, defaults={"writes_paused": True})
    with pytest.raises(InventoryPaused):
        _pay(order)
    _deny_raw(order, "payment_attempt_inventory_paused")
    assert not PaymentAttempt.objects.exists()


def test_retries_increment_sequence_and_create_one_outbox_each(order):
    _deny_payment(order, "PAYMENT_ATTEMPT_NUMBER_OUT_OF_SEQUENCE", "payment_attempt_number_sequence", 2)
    first = _pay(order)
    _advance(first, "FAILED")
    for invalid in (1, 3):
        _deny_payment(order, "PAYMENT_ATTEMPT_NUMBER_OUT_OF_SEQUENCE", "payment_attempt_number_sequence", invalid)
    second = _pay(order, 2)
    _advance(second, "FAILED")
    third = _pay(order, 3)
    assert set(order.payment_attempts.values_list("attempt_number", "status")) == {
        (1, "FAILED"), (2, "FAILED"), (3, "DISPATCHING"),
    }
    assert set(PaymentDispatchOutbox.objects.values_list("payment_attempt_id", flat=True)) == {
        first.pk, second.pk, third.pk,
    }


@pytest.mark.parametrize("status", NONFAILED)
def test_nonfailed_attempt_rejects_retry_cancellation_and_supersede(order, redis_db, status):
    attempt = _pay(order)
    _advance(attempt, status)
    revision = _revision(order)
    before = inventory_redis_snapshot(redis_db)
    _deny_payment(order, "PAYMENT_ATTEMPT_EXISTS", "payment_attempt_prior_failed", 2)
    with pytest.raises(orders.OrderCancellationDenied) as error:
        orders.cancel_order(order.pk, order.reservation.user_id)
    assert error.value.reason == "ORDER_PAYMENT_ATTEMPT_EXISTS"
    with pytest.raises(ReleaseIntentConflict, match="non-failed payment attempt"):
        record_release_intent(order.pk, uuid4())
    with pytest.raises(orders.OrderError, match="ACTIVE_ORDER_EXISTS"):
        _replace(order, revision)
    order.refresh_from_db()
    assert order.status == OrderStatus.PENDING_PAYMENT
    assert not OrderReleaseIntent.objects.exists()
    assert Order.objects.count() == 1 and PaymentDispatchOutbox.objects.count() == 1
    assert inventory_redis_snapshot(redis_db) == before


def test_can_cancel_after_all_attempts_fail(order):
    _advance(_pay(order), "FAILED")
    outcome = orders.cancel_order(order.pk, order.reservation.user_id)
    assert outcome.status == orders.OrderCancellationStatus.CANCELLED
    assert orders.cancel_order(order.pk, order.reservation.user_id) == outcome
    order.refresh_from_db()
    assert order.status == OrderStatus.CANCELLED and order.reservation.status == Reservation.Status.RELEASED


def test_can_replace_after_all_attempts_fail_and_start_new_numbering(order):
    _advance(_pay(order), "FAILED")
    replacement = _replace(order, _revision(order))
    assert _pay(replacement).attempt_number == 1
    order.refresh_from_db()
    assert order.status == OrderStatus.SUPERSEDED
    assert replacement.reservation_id == order.reservation_id


def _db_call(action, pid_queue):
    db = connections["default"]
    try:
        db.ensure_connection()
        pid_queue.put(db.connection.info.backend_pid)
        return action()
    finally:
        db.close()


def _wait_for_lock(blocked, blocker):
    deadline = monotonic() + 5
    with connection.cursor() as cursor:
        while monotonic() < deadline:
            cursor.execute("SELECT pg_blocking_pids(%s)", [blocked])
            if blocker in cursor.fetchone()[0]:
                return
            sleep(0.02)
    pytest.fail("Contender did not wait on the first transaction's PostgreSQL lock")


@pytest.mark.parametrize("operation", ["cancel", "supersede"])
@pytest.mark.parametrize("payment_first", [False, True])
def test_lifecycle_race_serializes_on_reservation(order, monkeypatch, operation, payment_first):
    buyer_id = order.reservation.user_id
    if operation == "supersede":
        revision = _revision(order)
        target, hook = orders, "_supersede"

        def lifecycle():
            return _replace(order, revision)
    else:
        target, hook = orders, "_lock_order"

        def lifecycle():
            return orders.cancel_order(order.pk, buyer_id)

    if payment_first:
        target, hook = payments, "_lock_order"
    locked, proceed = Event(), Event()
    original = getattr(target, hook)

    def pause_with_locks(*args, **kwargs):
        # Both callers already hold the reservation and order locks at this point.
        if hook == "_supersede":
            locked.set()
            assert proceed.wait(10)
        result = original(*args, **kwargs)
        if hook != "_supersede":
            locked.set()
            assert proceed.wait(10)
        return result

    monkeypatch.setattr(target, hook, pause_with_locks)
    first_pid, second_pid = Queue(), Queue()

    def pay():
        return _pay(order)

    with ThreadPoolExecutor(max_workers=2) as workers:
        first = workers.submit(_db_call, pay if payment_first else lifecycle, first_pid)
        try:
            assert locked.wait(10)
            second = workers.submit(_db_call, lifecycle if payment_first else pay, second_pid)
            _wait_for_lock(second_pid.get(timeout=5), first_pid.get(timeout=5))
        finally:
            proceed.set()
        first.result(timeout=10)
        if payment_first:
            with pytest.raises(orders.OrderError) as error:
                second.result(timeout=10)
            if operation == "cancel":
                assert error.value.reason == "ORDER_PAYMENT_ATTEMPT_EXISTS"
            else:
                assert error.value.code == "ACTIVE_ORDER_EXISTS"
        else:
            with pytest.raises(payments.PaymentAttemptDenied) as error:
                second.result(timeout=10)
            assert error.value.code in {"ORDER_NOT_PAYABLE", "ORDER_RELEASE_EXISTS"}

    order.refresh_from_db()
    assert order.payment_attempts.count() == PaymentDispatchOutbox.objects.count() == int(payment_first)
    if payment_first:
        assert order.status == OrderStatus.PENDING_PAYMENT
        assert order.reservation.status == Reservation.Status.HELD
        assert not OrderReleaseIntent.objects.exists()
    elif operation == "cancel":
        assert order.status == OrderStatus.CANCELLED and order.reservation.status == Reservation.Status.RELEASED
    else:
        assert order.status == OrderStatus.SUPERSEDED and order.reservation.status == Reservation.Status.HELD


def test_concurrent_retry_only_creates_one_followup_attempt_and_outbox(order):
    _advance(_pay(order), "FAILED")
    first_pid, second_pid = Queue(), Queue()
    inserted, proceed = Event(), Event()

    def retry_before_commit():
        with inventory_transaction():
            attempt = _pay(order, 2)
            inserted.set()
            assert proceed.wait(10)
        return attempt

    with ThreadPoolExecutor(max_workers=2) as workers:
        winner = workers.submit(_db_call, retry_before_commit, first_pid)
        try:
            assert inserted.wait(10)
            contender = workers.submit(_db_call, lambda: _pay(order, 2), second_pid)
            _wait_for_lock(second_pid.get(timeout=5), first_pid.get(timeout=5))
        finally:
            proceed.set()
        attempt = winner.result(timeout=10)
        with pytest.raises(payments.PaymentAttemptDenied, match="PAYMENT_ATTEMPT_EXISTS"):
            contender.result(timeout=10)
    assert order.payment_attempts.count() == PaymentDispatchOutbox.objects.count() == 2
    assert order.payment_attempts.get(attempt_number=2).pk == attempt.pk


@pytest.mark.parametrize("writer", ["service", "sql"])
def test_deadline_is_checked_after_lock_wait(order, writer):
    contender_pid = Queue()
    with ThreadPoolExecutor(max_workers=1) as workers:
        with transaction.atomic():
            blocker = connection.connection.info.backend_pid
            Reservation.objects.select_for_update().get(pk=order.reservation_id)
            attempt = workers.submit(_db_call, lambda: _pay(order) if writer == "service" else _raw(order), contender_pid)
            _wait_for_lock(contender_pid.get(timeout=5), blocker)
            # The deadline falls after the blocked statement started and before its lock is granted.
            Order.objects.filter(pk=order.pk).update(expires_at=Now())
        if writer == "service":
            with pytest.raises(payments.PaymentAttemptDenied, match="ORDER_PAYMENT_DEADLINE_PASSED"):
                attempt.result(timeout=10)
        else:
            with pytest.raises(IntegrityError) as error:
                attempt.result(timeout=10)
            assert error.value.__cause__.diag.constraint_name == "payment_attempt_order_deadline"
    assert not PaymentAttempt.objects.exists()


@pytest.mark.parametrize("status", [None, "FAILED", *NONFAILED])
@pytest.mark.parametrize("restore", [False, True])
def test_expiry_and_rebuild_preserve_stock_and_reconcile_unresolved_payments(order, redis_db, status, restore):
    if status:
        attempt = _pay(order)
        _advance(attempt, status)
    engine = Inventory(order.reservation.ticket_type_id)
    assert engine.available() == 8
    make_due(engine, order, redis_db)
    if restore:
        redis_db.unlink(*engine.keys)
        assert rebuild_inventory(confirm=True)["expired_holds"] == 1
    else:
        assert expire_reservation(order.reservation_id) == Reservation.Status.EXPIRED

    order.refresh_from_db()
    assert order.reservation.status == Reservation.Status.EXPIRED
    assert order.status == (OrderStatus.RECONCILING if status in NONFAILED else OrderStatus.EXPIRED)
    assert engine.available() == 10
    assert engine.inspect_hold(order.reservation_id)["status"] == Reservation.Status.EXPIRED
    assert expire_reservation(order.reservation_id) == Reservation.Status.EXPIRED
    assert rebuild_inventory(confirm=True)["expired_holds"] == 0 and engine.available() == 10
    if status:
        attempt.refresh_from_db()
        assert attempt.status == status


@pytest.mark.parametrize("payment_first", [False, True])
def test_live_expiry_and_payment_compete_on_one_reservation(order, redis_db, payment_first):
    engine = Inventory(order.reservation.ticket_type_id)
    first_pid, second_pid = Queue(), Queue()
    locked, proceed = Event(), Event()

    def pay_and_make_due():
        with inventory_transaction():
            result = _pay(order)
            make_due(engine, order, redis_db)
            locked.set()
            assert proceed.wait(10)
        return result

    def expire():
        return expire_reservation(order.reservation_id)

    if not payment_first:
        make_due(engine, order, redis_db)

    with ThreadPoolExecutor(max_workers=2) as workers:
        if payment_first:
            first = workers.submit(_db_call, pay_and_make_due, first_pid)
            try:
                assert locked.wait(10)
                second = workers.submit(_db_call, expire, second_pid)
                _wait_for_lock(second_pid.get(timeout=5), first_pid.get(timeout=5))
            finally:
                proceed.set()
            first.result(timeout=10)
            assert second.result(timeout=10) == Reservation.Status.EXPIRED
        else:
            # Keep the real expiry in-flight while the payment caller waits on its row lock.
            original_expire = Inventory.expire

            def pause_expiry(inventory, *args, **kwargs):
                locked.set()
                assert proceed.wait(10)
                return original_expire(inventory, *args, **kwargs)

            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(Inventory, "expire", pause_expiry)
                first = workers.submit(_db_call, expire, first_pid)
                try:
                    assert locked.wait(10)
                    contender = workers.submit(_db_call, lambda: _pay(order), second_pid)
                    _wait_for_lock(second_pid.get(timeout=5), first_pid.get(timeout=5))
                finally:
                    proceed.set()
                assert first.result(timeout=10) == Reservation.Status.EXPIRED
                with pytest.raises(payments.PaymentAttemptDenied, match="ORDER_NOT_PAYABLE"):
                    contender.result(timeout=10)

    order.refresh_from_db()
    expected = OrderStatus.RECONCILING if payment_first else OrderStatus.EXPIRED
    assert order.status == expected and order.reservation.status == Reservation.Status.EXPIRED
    assert order.payment_attempts.count() == PaymentDispatchOutbox.objects.count() == int(payment_first)
    assert engine.available() == 10


def test_cancellation_commits_reconciliation_for_legacy_expired_reservation(order, redis_db):
    attempt = _pay(order)
    engine = Inventory(order.reservation.ticket_type_id)
    make_due(engine, order, redis_db)
    assert expire_reservation(order.reservation_id) == Reservation.Status.EXPIRED
    Order.objects.filter(pk=order.pk).update(status=OrderStatus.PENDING_PAYMENT)
    snapshot = inventory_redis_snapshot(redis_db)

    with pytest.raises(orders.OrderCancellationDenied) as error:
        orders.cancel_order(order.pk, order.reservation.user_id)
    assert error.value.reason == "ORDER_RECONCILING"
    order.refresh_from_db()
    attempt.refresh_from_db()
    assert order.status == OrderStatus.RECONCILING and attempt.status == "DISPATCHING"
    assert not OrderReleaseIntent.objects.exists()
    assert inventory_redis_snapshot(redis_db) == snapshot


def test_recovery_fails_closed_for_legacy_dispatching_release_with_payment(order, redis_db):
    _pay(order)
    OrderReleaseIntent.objects.create(operation_id=uuid4(), order=order, status="DISPATCHING")
    snapshot = inventory_redis_snapshot(redis_db)
    with pytest.raises(RecoveryError, match="non-failed payment attempt"):
        rebuild_inventory()
    assert inventory_redis_snapshot(redis_db) == snapshot


def test_migration_round_trip_keeps_legacy_rows_and_reservation_history_guard(order):
    replacement = _replace(order, _revision(order))
    previous = [("payments", "0004_payment_dispatch_outbox")]
    lifecycle_migration = [("payments", "0005_payment_attempt_lifecycle")]
    latest = MigrationExecutor(connection).loader.graph.leaf_nodes()
    try:
        state = MigrationExecutor(connection).migrate(previous)
        old_guard = _guard_definitions()
        legacy_id = _raw(order, 4)
        row = state.apps.get_model("payments", "PaymentAttempt").objects.filter(pk=legacy_id)
        before = row.values().get()

        MigrationExecutor(connection).migrate(lifecycle_migration)
        upgraded = _guard_definitions()
        assert upgraded[0] != old_guard[0] and upgraded[1:] == old_guard[1:]
        assert row.values().get() == before
        _deny_payment(replacement, "PAYMENT_ATTEMPT_EXISTS", "payment_attempt_prior_failed")

        MigrationExecutor(connection).migrate(previous)
        assert _guard_definitions() == old_guard
        assert row.values().get() == before

        MigrationExecutor(connection).migrate(lifecycle_migration)
        assert _guard_definitions() == upgraded
        assert row.values().get() == before
        _deny_payment(replacement, "PAYMENT_ATTEMPT_EXISTS", "payment_attempt_prior_failed")
    finally:
        MigrationExecutor(connection).migrate(latest)
