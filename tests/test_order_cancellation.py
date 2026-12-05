import json
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier, Event
from uuid import uuid4

import pytest
from django.contrib.auth import get_user_model
from django.db import connections
from django.test import override_settings
from django.utils import timezone

from inventory import recovery, reservation_service, services
from inventory.models import Reservation, ReservationExpiryIntent
from inventory.tasks import expire_due_reservations
from orders import release_intents, services as order_services
from orders.models import Order, OrderReleaseIntent
from orders.release_intents import ReleaseExpiryIncomplete, record_release_intent
from orders.services import OrderCancellationResult, OrderCancellationStatus, OrderError, cancel_order, create_order
from test_inventory import disable_broker_publish, inventory_redis_snapshot, redis_db
from test_orders import open_checkout
from test_release_intents import _set_test_deadline


pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def checkout(redis_db, settings):
    settings.TICKET_PRICE_CURRENCY = "USD"
    ticket, buyer, purchase = open_checkout("cancel-service")
    order, _ = create_order(purchase.pk, user_id=buyer.pk)
    return services.Inventory(ticket.pk), buyer.pk, order


def _intent_for(order):
    return OrderReleaseIntent.objects.get(order=order)


def _assert_cancelled(engine, order, result):
    order.refresh_from_db()
    intent = _intent_for(order)
    assert result == OrderCancellationResult("CANCELLED", order.pk, intent.pk)
    assert (order.status, order.reservation.status, intent.status) == ("CANCELLED", "RELEASED", "APPLIED")
    receipt = engine.inspect_hold(order.reservation_id)
    assert receipt["status"] == "RELEASED" and receipt["operation_id"] == str(intent.pk)
    assert receipt["release_decision_at_ms"] < receipt["expires_at_ms"]
    assert "expiry_score" not in receipt
    assert engine.available() == 10


def _assert_expired(engine, order):
    order.refresh_from_db()
    assert (order.status, order.reservation.status) == ("EXPIRED", "EXPIRED")
    expiry = ReservationExpiryIntent.objects.get(reservation_id=order.reservation_id)
    assert expiry.status == "APPLIED"
    receipt = engine.inspect_hold(order.reservation_id)
    assert receipt["status"] == "EXPIRED" and receipt["operation_id"] == str(expiry.pk)
    assert receipt["operation_type"] == "EXPIRE" and "expiry_score" not in receipt
    assert engine.available() == 10


def _separate_connection(action):
    db = connections["default"]
    try:
        db.ensure_connection()
        return db.connection.info.backend_pid, action()
    finally:
        db.close()


def test_cancel_commits_intent_before_dispatch_and_replays_result(checkout, redis_db, monkeypatch):
    engine, buyer, order = checkout
    coordinate = order_services.coordinate_release_intent
    dispatched = []

    def inspect_commit(operation_id, *, using):
        assert connections[using].get_autocommit()
        assert _intent_for(order).pk == operation_id
        dispatched.append(operation_id)
        return coordinate(operation_id, using=using)

    monkeypatch.setattr(order_services, "coordinate_release_intent", inspect_commit)
    result = cancel_order(order.pk, buyer)
    _assert_cancelled(engine, order, result)
    after = inventory_redis_snapshot(redis_db)
    assert cancel_order(order.pk, buyer) == result
    assert dispatched == [result.operation_id]
    assert inventory_redis_snapshot(redis_db) == after


def test_cancel_reuses_prepared_intent(checkout):
    engine, buyer, order = checkout
    prepared = record_release_intent(order.pk, uuid4())
    result = cancel_order(order.pk, buyer)
    assert result.operation_id == prepared.pk
    _assert_cancelled(engine, order, result)


def test_unowned_order_and_unknown_order_have_same_result(checkout, redis_db):
    engine, _, order = checkout
    other = get_user_model().objects.create_user(username="not-the-owner")
    before = inventory_redis_snapshot(redis_db)
    for order_id in (order.pk, uuid4(), "not-a-uuid"):
        with pytest.raises(OrderError) as denied:
            cancel_order(order_id, other.pk)
        assert (denied.value.code, denied.value.http_status) == ("ORDER_NOT_FOUND", 404)
    assert not OrderReleaseIntent.objects.exists()
    assert inventory_redis_snapshot(redis_db) == before
    assert engine.available() == 8


@pytest.mark.parametrize(("status", "paid"), [
    ("PAID", True), ("PENDING_PAYMENT", True), ("RECONCILING", False), ("SUPERSEDED", False),
])
def test_cancel_rejects_paid_and_ineligible_orders(checkout, redis_db, status, paid):
    _, buyer, order = checkout
    Order.objects.filter(pk=order.pk).update(status=status, paid_at=timezone.now() if paid else None)
    before = inventory_redis_snapshot(redis_db)

    with pytest.raises(OrderError, match="ORDER_NOT_CANCELLABLE"):
        cancel_order(order.pk, buyer)

    order.refresh_from_db()
    assert order.status == status and (order.paid_at is not None) == paid
    assert not OrderReleaseIntent.objects.exists()
    assert inventory_redis_snapshot(redis_db) == before


@pytest.mark.parametrize(("order_status", "reservation_status"), [
    ("PENDING_PAYMENT", "RELEASED"), ("PENDING_PAYMENT", "CONSUMED"),
    ("CANCELLED", "HELD"), ("CANCELLED", "EXPIRED"), ("EXPIRED", "HELD"),
])
def test_cancel_rejects_inconsistent_ledger_states(checkout, redis_db, order_status, reservation_status):
    _, buyer, order = checkout
    Order.objects.filter(pk=order.pk).update(status=order_status)
    Reservation.objects.filter(pk=order.reservation_id).update(status=reservation_status)
    before = inventory_redis_snapshot(redis_db)

    with pytest.raises(OrderError, match="ORDER_CANCELLATION_CONFLICT"):
        cancel_order(order.pk, buyer)

    assert not OrderReleaseIntent.objects.exists()
    assert inventory_redis_snapshot(redis_db) == before


@pytest.mark.parametrize("inconsistent", ["order", "reservation", "intent"])
def test_claimed_applied_must_match_all_three_committed_rows(checkout, redis_db, monkeypatch, inconsistent):
    _, buyer, order = checkout
    before = inventory_redis_snapshot(redis_db)

    def report_applied(operation_id, *, using):
        if inconsistent != "order":
            Order.objects.filter(pk=order.pk).update(status="CANCELLED")
        if inconsistent != "reservation":
            Reservation.objects.filter(pk=order.reservation_id).update(status="RELEASED")
        if inconsistent != "intent":
            OrderReleaseIntent.objects.filter(pk=operation_id).update(status="APPLIED")
        intent = _intent_for(order)
        intent.status = "APPLIED"
        return intent

    monkeypatch.setattr(order_services, "coordinate_release_intent", report_applied)
    with pytest.raises(OrderError, match="ORDER_CANCELLATION_CONFLICT"):
        cancel_order(order.pk, buyer)
    assert inventory_redis_snapshot(redis_db) == before


def test_payment_deadline_does_not_prevent_cancellation(checkout):
    engine, buyer, order = checkout
    now = timezone.now()
    Order.objects.filter(pk=order.pk).update(
        created_at=now - timedelta(minutes=2), expires_at=now - timedelta(minutes=1),
    )

    _assert_cancelled(engine, order, cancel_order(order.pk, buyer))


def test_due_reservation_hands_off_and_replays_as_expired(checkout, redis_db):
    engine, buyer, order = checkout
    _set_test_deadline(engine, order, redis_db, offset_ms=-1_000)

    result = cancel_order(order.pk, buyer)

    intent = _intent_for(order)
    assert result == OrderCancellationResult("EXPIRED", order.pk, intent.pk)
    assert (intent.status, intent.rejection_reason) == ("REJECTED", "DEADLINE_PASSED")
    _assert_expired(engine, order)
    after = inventory_redis_snapshot(redis_db)
    assert cancel_order(order.pk, buyer) == result
    assert inventory_redis_snapshot(redis_db) == after


def test_pending_order_with_expired_reservation_syncs_without_redis_write(checkout, redis_db):
    engine, buyer, order = checkout
    _set_test_deadline(engine, order, redis_db, offset_ms=-1_000)
    assert reservation_service.expire_reservation(order.reservation_id) == "EXPIRED"
    Order.objects.filter(pk=order.pk).update(status="PENDING_PAYMENT")
    before = inventory_redis_snapshot(redis_db)

    result = cancel_order(order.pk, buyer)

    assert result == OrderCancellationResult("EXPIRED", order.pk, None)
    _assert_expired(engine, order)
    assert not OrderReleaseIntent.objects.exists()
    assert inventory_redis_snapshot(redis_db) == before


def test_expired_reservation_rejects_prepared_cancellation_intent(checkout, redis_db, monkeypatch):
    engine, buyer, order = checkout
    _set_test_deadline(engine, order, redis_db, offset_ms=-1_000)
    assert reservation_service.expire_reservation(order.reservation_id) == "EXPIRED"
    _assert_expired(engine, order)

    # Simulate a historical order and intent left behind after inventory expired.
    Order.objects.filter(pk=order.pk).update(status="PENDING_PAYMENT")
    operation_id = uuid4()
    intent = OrderReleaseIntent.objects.create(
        operation_id=operation_id, order=order, status=OrderReleaseIntent.Status.PREPARED,
    )
    before = inventory_redis_snapshot(redis_db)
    models = (Order, Reservation, OrderReleaseIntent, ReservationExpiryIntent)
    record_counts = tuple(model.objects.count() for model in models)

    def unexpected_inventory_operation(*args, **kwargs):
        pytest.fail("Reconciling a confirmed expiry must not call Redis")

    expected = OrderCancellationResult(OrderCancellationStatus.EXPIRED, order.pk, operation_id)
    with monkeypatch.context() as patch:
        patch.setattr(services.Inventory, "release", unexpected_inventory_operation)
        patch.setattr(services.Inventory, "_run", unexpected_inventory_operation)
        for _ in range(2):
            assert cancel_order(order.pk, buyer) == expected
            order.refresh_from_db()
            intent.refresh_from_db()
            assert (order.status, order.reservation.status, intent.status) == ("EXPIRED", "EXPIRED", "REJECTED")
            assert _intent_for(order).pk == operation_id
            assert tuple(model.objects.count() for model in models) == record_counts
            assert inventory_redis_snapshot(redis_db) == before

    _assert_expired(engine, order)


def test_unavailable_redis_leaves_dispatching_and_retry_pending(checkout, redis_db):
    engine, buyer, order = checkout
    before = inventory_redis_snapshot(redis_db)
    with override_settings(INVENTORY_REDIS_URL="redis://127.0.0.1:1/4", INVENTORY_REDIS_TIMEOUT=0.1):
        with pytest.raises(services.InventoryUnavailable):
            cancel_order(order.pk, buyer)
        intent = _intent_for(order)
        assert cancel_order(order.pk, buyer) == OrderCancellationResult("PENDING", order.pk, intent.pk)
    order.refresh_from_db()
    assert (order.status, order.reservation.status, intent.status) == ("PENDING_PAYMENT", "HELD", "DISPATCHING")
    assert engine.available() == 8
    assert inventory_redis_snapshot(redis_db) == before


def test_inconsistent_redis_receipt_fails_closed(checkout, redis_db):
    engine, buyer, order = checkout
    reservation_id = str(order.reservation_id)
    record = json.loads(redis_db.hget(engine.keys[1], reservation_id))
    redis_db.hset(engine.keys[1], reservation_id, json.dumps({**record, "quantity": record["quantity"] - 1}))
    before = inventory_redis_snapshot(redis_db)

    with pytest.raises(OrderError, match="ORDER_CANCELLATION_CONFLICT"):
        cancel_order(order.pk, buyer)

    order.refresh_from_db()
    assert (order.status, order.reservation.status, _intent_for(order).status) == (
        "PENDING_PAYMENT", "HELD", "DISPATCHING",
    )
    assert inventory_redis_snapshot(redis_db) == before


def test_lost_release_reply_is_pending_until_existing_recovery_completes(checkout, redis_db, monkeypatch):
    engine, buyer, order = checkout
    release = services.Inventory.release

    def lose_reply(*args, **kwargs):
        assert release(*args, **kwargs)["status"] == "RELEASED"
        raise services.InventoryUnavailable("Lost release reply")

    monkeypatch.setattr(services.Inventory, "release", lose_reply)
    with pytest.raises(services.InventoryUnavailable, match="Lost release reply"):
        cancel_order(order.pk, buyer)
    intent = _intent_for(order)
    order.refresh_from_db()
    assert (order.status, order.reservation.status, intent.status) == ("PENDING_PAYMENT", "HELD", "DISPATCHING")
    before = inventory_redis_snapshot(redis_db)
    assert engine.available() == 10 and engine.inspect_hold(order.reservation_id)["operation_id"] == str(intent.pk)
    assert cancel_order(order.pk, buyer) == OrderCancellationResult("PENDING", order.pk, intent.pk)
    assert inventory_redis_snapshot(redis_db) == before

    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 1
    _assert_cancelled(engine, order, cancel_order(order.pk, buyer))


def test_incomplete_expiry_is_preserved_on_cancellation_retry(checkout, redis_db, monkeypatch):
    engine, buyer, order = checkout
    _set_test_deadline(engine, order, redis_db, offset_ms=-1_000)
    with monkeypatch.context() as patch:
        patch.setattr(services.Inventory, "expire", lambda *args, **kwargs: {"status": "NOT_DUE"})
        with pytest.raises(ReleaseExpiryIncomplete) as failed:
            cancel_order(order.pk, buyer)

    intent = _intent_for(order)
    assert (intent.status, intent.rejection_reason) == ("REJECTED", "DEADLINE_PASSED")
    assert failed.value.status == reservation_service.EXPIRY_RECOVERY_REQUIRED
    assert engine.available() == 8
    before = inventory_redis_snapshot(redis_db)
    with pytest.raises(ReleaseExpiryIncomplete) as retry:
        cancel_order(order.pk, buyer)
    assert retry.value.status == failed.value.status
    assert inventory_redis_snapshot(redis_db) == before
    assert _intent_for(order).pk == intent.pk

    assert recovery.rebuild_inventory(confirm=True)["reconciled_expiry_intents"] == 1
    assert cancel_order(order.pk, buyer) == OrderCancellationResult("EXPIRED", order.pk, intent.pk)
    _assert_expired(engine, order)


def test_concurrent_cancels_share_one_generated_uuid_and_one_release(checkout, monkeypatch):
    engine, buyer, order = checkout
    ready_to_coordinate = Barrier(2)
    coordinate = order_services.coordinate_release_intent
    release = services.Inventory.release
    generated = []
    credited = []

    def generate():
        identifier = uuid4()
        generated.append(identifier)
        return identifier

    def coordinate_together(operation_id, *, using):
        ready_to_coordinate.wait(10)
        return coordinate(operation_id, using=using)

    def credit_once(*args, **kwargs):
        credited.append(kwargs["operation_id"])
        return release(*args, **kwargs)

    monkeypatch.setattr(release_intents, "uuid4", generate)
    monkeypatch.setattr(order_services, "coordinate_release_intent", coordinate_together)
    monkeypatch.setattr(services.Inventory, "release", credit_once)
    with ThreadPoolExecutor(max_workers=2) as executor:
        calls = [executor.submit(_separate_connection, lambda: cancel_order(order.pk, buyer)) for _ in range(2)]
        (first_pid, first), (second_pid, second) = [call.result(15) for call in calls]

    assert first_pid != second_pid
    assert {first.status, second.status} <= {"PENDING", "CANCELLED"}
    assert "CANCELLED" in {first.status, second.status}
    assert generated == credited == [first.operation_id] == [second.operation_id]
    _assert_cancelled(engine, order, next(result for result in (first, second) if result.status == "CANCELLED"))


def test_retry_can_observe_dispatching_while_release_is_in_flight(checkout, monkeypatch):
    engine, buyer, order = checkout
    original_lock = release_intents._lock_order
    ready_to_release = Event()
    resume_release = Event()
    lock_calls = 0

    def pause_before_release(*args, **kwargs):
        nonlocal lock_calls
        lock_calls += 1
        if lock_calls == 2:
            ready_to_release.set()
            assert resume_release.wait(10)
        return original_lock(*args, **kwargs)

    monkeypatch.setattr(release_intents, "_lock_order", pause_before_release)
    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(_separate_connection, lambda: cancel_order(order.pk, buyer))
        try:
            assert ready_to_release.wait(10)
            second = executor.submit(_separate_connection, lambda: cancel_order(order.pk, buyer))
            second_pid, retry = second.result(8)
            assert retry.status == "PENDING"
            assert engine.available() == 8
        finally:
            resume_release.set()
        first_pid, completed = first.result(10)

    assert first_pid != second_pid
    assert retry.operation_id == completed.operation_id
    _assert_cancelled(engine, order, completed)


@pytest.mark.parametrize("existing_deadline_rejection", [False, True])
def test_cancel_and_beat_compete_for_expiry(checkout, redis_db, monkeypatch, existing_deadline_rejection):
    engine, buyer, order = checkout
    _set_test_deadline(engine, order, redis_db, offset_ms=-1_000)
    start = Barrier(2)
    expire = services.Inventory.expire
    credits = []

    if existing_deadline_rejection:
        def stop_handoff(*args, **kwargs):
            raise services.InventoryUnavailable("Interrupted before expiry")

        with monkeypatch.context() as patch:
            patch.setattr(reservation_service, "expire_reservation", stop_handoff)
            with pytest.raises(services.InventoryUnavailable, match="Interrupted before expiry"):
                cancel_order(order.pk, buyer)
        original_id = _intent_for(order).pk

    def count_expiry(*args, **kwargs):
        credits.append(kwargs["operation_id"])
        return expire(*args, **kwargs)

    def cancel():
        start.wait(10)
        try:
            return cancel_order(order.pk, buyer).status
        except ReleaseExpiryIncomplete as error:
            assert error.status == reservation_service.EXPIRY_RECOVERY_REQUIRED
            return "PENDING"

    def beat():
        start.wait(10)
        return expire_due_reservations()

    monkeypatch.setattr(services.Inventory, "expire", count_expiry)
    with ThreadPoolExecutor(max_workers=2) as executor:
        cancellation = executor.submit(_separate_connection, cancel)
        scan = executor.submit(_separate_connection, beat)
        cancel_pid, status = cancellation.result(15)
        beat_pid, scanned = scan.result(15)

    assert cancel_pid != beat_pid
    assert status in ("EXPIRED", "PENDING") and scanned in (0, 1)
    _assert_expired(engine, order)
    assert credits == [ReservationExpiryIntent.objects.get(reservation_id=order.reservation_id).pk]
    replay = cancel_order(order.pk, buyer)
    assert replay.status == "EXPIRED"
    if existing_deadline_rejection:
        assert replay.operation_id == original_id
