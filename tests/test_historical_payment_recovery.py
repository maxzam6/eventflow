import json
from io import StringIO
from uuid import uuid4

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from django.utils import timezone
from redis import Redis

from inventory import recovery
from inventory.models import InventoryControl, Reservation, ReservationExpiryIntent
from inventory.relation_checks import epoch_ms
from inventory.reservation_service import expire_reservation
from inventory.services import Inventory
from orders.models import Order, OrderReleaseIntent, OrderStatus
from orders.release_intents import coordinate_release_intent, persist_release, record_release_intent
from payments.models import PaymentAttempt, PaymentDispatchOutbox
from test_inventory import disable_broker_publish, inventory_redis_snapshot, redis_db
from test_payment_attempts import order
from test_payment_lifecycle import NONFAILED, _advance, _pay, _replace, _revision
from test_release_intents import make_due


pytestmark = pytest.mark.django_db(transaction=True)


def _rebuild(mode):
    output = StringIO()
    call_command("rebuild_inventory", mode, stdout=output)
    return json.loads(output.getvalue())


def _ledger(*, include_release=True):
    models = [Order, Reservation, ReservationExpiryIntent, PaymentAttempt, PaymentDispatchOutbox]
    if include_release:
        models.append(OrderReleaseIntent)
    return [list(model.objects.order_by("pk").values()) for model in models]


def _legacy_intent(order, status):
    return OrderReleaseIntent.objects.create(operation_id=uuid4(), order=order, status=status)


def _release_receipt(engine, order, intent):
    reservation = order.reservation
    receipt = engine.release(
        reservation.pk, operation_id=intent.pk, quantity=reservation.quantity,
        expires_at_ms=epoch_ms(reservation.expires_at),
    )
    assert receipt["status"] == "RELEASED" and receipt["operation_id"] == str(intent.pk)
    return receipt


def _assert_gates_closed(redis, engine):
    assert InventoryControl.objects.get(pk=1).writes_paused
    assert redis.get(engine.keys[4]) == "rebuilding"


def _assert_recovery_refuses(redis, engine, message):
    before = _ledger()
    controls = list(InventoryControl.objects.order_by("pk").values())
    snapshot = inventory_redis_snapshot(redis)
    with pytest.raises(CommandError, match=message):
        _rebuild("--check")
    assert list(InventoryControl.objects.order_by("pk").values()) == controls
    assert not redis.exists(engine.keys[4])
    assert _ledger() == before
    assert inventory_redis_snapshot(redis) == snapshot

    with pytest.raises(CommandError, match=message):
        _rebuild("--confirm")
    _assert_gates_closed(redis, engine)
    assert _ledger() == before
    assert inventory_redis_snapshot(redis) == snapshot


@pytest.mark.parametrize(
    "payment_status, order_status",
    [(status, OrderStatus.PENDING_PAYMENT) for status in NONFAILED]
    + [("UNKNOWN", OrderStatus.RECONCILING), ("SUCCEEDED", OrderStatus.PAID)],
)
def test_prepared_without_receipt_is_reported_then_rejected_without_stock_credit(
    order, redis_db, payment_status, order_status,
):
    _advance(_pay(order), payment_status)
    if order_status != OrderStatus.PENDING_PAYMENT:
        paid_at = timezone.now() if order_status == OrderStatus.PAID else None
        Order.objects.filter(pk=order.pk).update(status=order_status, paid_at=paid_at)
    intent = _legacy_intent(order, "PREPARED")
    engine = Inventory(order.reservation.ticket_type_id)
    snapshot = inventory_redis_snapshot(redis_db)
    before = _ledger()
    protected = _ledger(include_release=False)
    controls = list(InventoryControl.objects.order_by("pk").values())

    preview = _rebuild("--check")
    assert (preview["payment_conflict_rejections"], preview["pending_releases"], preview["reconciled_releases"]) == (1, 1, 0)
    assert _ledger() == before
    assert inventory_redis_snapshot(redis_db) == snapshot
    assert list(InventoryControl.objects.order_by("pk").values()) == controls
    assert not redis_db.exists(engine.keys[4])

    report = _rebuild("--confirm")
    assert (report["payment_conflict_rejections"], report["pending_releases"], report["reconciled_releases"]) == (1, 0, 0)
    intent.refresh_from_db()
    assert intent.status == "REJECTED" and intent.rejection_reason is None
    assert _ledger(include_release=False) == protected
    assert not InventoryControl.objects.get(pk=1).writes_paused
    assert not redis_db.exists(engine.keys[4])
    live = engine.inspect_hold(order.reservation_id)
    assert live["status"] == "HELD" and "operation_id" not in live
    assert engine.available() == 8
    assert _rebuild("--confirm")["payment_conflict_rejections"] == 0
    assert engine.available() == 8


@pytest.mark.parametrize("evidence", ["receipt", "lost", "stock"])
def test_prepared_conflict_fails_closed_without_clean_redis_evidence(order, redis_db, evidence):
    _pay(order)
    intent = _legacy_intent(order, "PREPARED")
    engine = Inventory(order.reservation.ticket_type_id)
    if evidence == "receipt":
        _release_receipt(engine, order, intent)
        message = "prepared operation has a release receipt"
    elif evidence == "lost":
        redis_db.unlink(*engine.keys)
        message = "missing Redis evidence for PREPARED release"
    else:
        redis_db.set(engine.keys[0], 10)
        message = "stock disagrees with the credited terminal state"
    _assert_recovery_refuses(redis_db, engine, message)


@pytest.mark.parametrize("expired", [False, True], ids=["held", "tagged-expiry"])
def test_prepared_conflict_rejects_incomplete_release_decision_evidence(order, redis_db, expired):
    _advance(_pay(order), "UNKNOWN")
    engine = Inventory(order.reservation.ticket_type_id)
    if expired:
        make_due(engine, order, redis_db)
        assert expire_reservation(order.reservation_id) == "EXPIRED"
    _legacy_intent(order, "PREPARED")

    rid = str(order.reservation_id)
    reservations = engine.keys[1]
    record = json.loads(redis_db.hget(reservations, rid))
    if expired:
        assert record["status"] == "EXPIRED" and record["operation_type"] == "EXPIRE"
        assert "operation_id" in record
    else:
        assert record["status"] == "HELD" and "operation_id" not in record
    record["release_decision_at_ms"] = record["expires_at_ms"] - 1
    redis_db.hset(reservations, rid, json.dumps(record))

    _assert_recovery_refuses(redis_db, engine, "Redis release decision evidence is incomplete or inconsistent")


@pytest.mark.parametrize("failure", ["verify", "open"])
def test_failed_rebuild_does_not_reject_prepared_payment_conflict(order, redis_db, monkeypatch, failure):
    _pay(order)
    intent = _legacy_intent(order, "PREPARED")
    engine = Inventory(order.reservation.ticket_type_id)
    before = _ledger()
    evaluate = Redis.eval

    def fail_verify(*args):
        raise recovery.RecoveryError("Injected rebuild failure")

    def fail_open(client, script, numkeys, *args):
        if script == recovery.OPEN_WRITES:
            assert evaluate(client, script, numkeys, *args) == 1
            raise recovery.RecoveryError("Injected rebuild failure")
        return evaluate(client, script, numkeys, *args)

    with monkeypatch.context() as patch:
        if failure == "verify":
            patch.setattr(recovery, "_verify_plan", fail_verify)
        else:
            patch.setattr(Redis, "eval", fail_open)
        with pytest.raises(CommandError, match="Injected rebuild failure"):
            _rebuild("--confirm")
    _assert_gates_closed(redis_db, engine)
    assert _ledger() == before
    assert redis_db.get(engine.keys[0]) == "8"
    assert _rebuild("--confirm")["payment_conflict_rejections"] == 1
    intent.refresh_from_db()
    assert intent.status == "REJECTED" and engine.available() == 8


@pytest.mark.parametrize("has_receipt", [False, True])
def test_dispatching_conflict_stops_before_replay_or_stock_write(order, redis_db, has_receipt):
    _pay(order)
    intent = _legacy_intent(order, "DISPATCHING")
    engine = Inventory(order.reservation.ticket_type_id)
    if has_receipt:
        _release_receipt(engine, order, intent)
    _assert_recovery_refuses(redis_db, engine, "DISPATCHING release conflicts with a non-failed payment attempt")
    assert redis_db.get(engine.keys[0]) == ("10" if has_receipt else "8")


@pytest.mark.parametrize("has_replacement", [False, True])
def test_applied_conflict_preserves_release_receipt_and_orders(order, redis_db, has_replacement):
    payment_order = _replace(order, _revision(order)) if has_replacement else order
    _advance(_pay(payment_order), "SUCCEEDED")
    intent = _legacy_intent(order, "DISPATCHING")
    engine = Inventory(order.reservation.ticket_type_id)
    _release_receipt(engine, order, intent)
    persist_release(intent, order, order.reservation, "default")
    rid = str(order.reservation_id)
    receipt = redis_db.hget(engine.keys[1], rid)

    _assert_recovery_refuses(
        redis_db, engine, "APPLIED release conflicts with non-failed payment attempt; provider reconciliation required",
    )
    assert redis_db.hget(engine.keys[1], rid) == receipt
    assert redis_db.get(engine.keys[0]) == "10"
    assert redis_db.zscore(engine.keys[2], rid) is None


@pytest.mark.parametrize(("status", "lose_redis"), [
    ("PREPARED", False), ("DISPATCHING", False), ("DISPATCHING", True), ("APPLIED", False), ("APPLIED", True),
])
def test_failed_payment_history_preserves_normal_release_recovery(order, redis_db, status, lose_redis):
    attempt = _pay(order)
    _advance(attempt, "FAILED")
    historical_payment = PaymentAttempt.objects.values().get(pk=attempt.pk)
    engine = Inventory(order.reservation.ticket_type_id)
    intent = record_release_intent(order.pk, uuid4())
    if status == "APPLIED":
        assert coordinate_release_intent(intent.pk).status == "APPLIED"
    elif status == "DISPATCHING":
        OrderReleaseIntent.objects.filter(pk=intent.pk).update(status=status)
        _release_receipt(engine, order, intent)
    if lose_redis:
        redis_db.unlink(*engine.keys)

    preview = _rebuild("--check")
    report = _rebuild("--confirm")
    assert preview["payment_conflict_rejections"] == report["payment_conflict_rejections"] == 0
    assert report["reconciled_releases"] == int(status == "DISPATCHING")
    assert PaymentAttempt.objects.values().get(pk=attempt.pk) == historical_payment
    order.refresh_from_db()
    intent.refresh_from_db()
    live = engine.inspect_hold(order.reservation_id)
    if status == "PREPARED":
        assert order.status == OrderStatus.PENDING_PAYMENT and order.reservation.status == "HELD"
        assert live["status"] == "HELD" and "operation_id" not in live
        assert intent.status == "PREPARED" and engine.available() == 8
    else:
        assert order.status == OrderStatus.CANCELLED and order.reservation.status == "RELEASED"
        assert live["status"] == "RELEASED" and live["operation_id"] == str(intent.pk)
        assert intent.status == "APPLIED" and engine.available() == 10
        assert _rebuild("--confirm")["reconciled_releases"] == 0
        assert engine.available() == 10


@pytest.mark.parametrize("has_expiry_receipt", [False, True])
def test_recovery_completes_expiry_with_prepared_release_and_nonfailed_payment(order, redis_db, has_expiry_receipt):
    attempt = _pay(order)
    _advance(attempt, "UNKNOWN")
    before = PaymentAttempt.objects.values().get(pk=attempt.pk)
    engine = Inventory(order.reservation.ticket_type_id)
    intent = _legacy_intent(order, "PREPARED")
    deadline = make_due(engine, order, redis_db)
    expiry = ReservationExpiryIntent.objects.create(reservation_id=order.reservation_id)
    if has_expiry_receipt:
        receipt = engine.expire(
            order.reservation_id, operation_id=expiry.pk, quantity=order.reservation.quantity,
            expires_at_ms=deadline,
        )
        assert receipt["status"] == "EXPIRED" and receipt["operation_id"] == str(expiry.pk)
    assert _rebuild("--check")["payment_conflict_rejections"] == 1
    report = _rebuild("--confirm")
    assert (report["reconciled_expiry_intents"], report["reconciled_releases"], report["pending_releases"]) == (1, 0, 0)
    intent.refresh_from_db()
    expiry.refresh_from_db()
    order.refresh_from_db()
    assert intent.status == "REJECTED" and expiry.status == "APPLIED"
    assert order.status == OrderStatus.RECONCILING and order.reservation.status == "EXPIRED"
    assert PaymentAttempt.objects.values().get(pk=attempt.pk) == before
    live = engine.inspect_hold(order.reservation_id)
    assert live["status"] == "EXPIRED" and live["operation_id"] == str(expiry.pk)
    assert engine.available() == 10
    assert _rebuild("--confirm")["reconciled_expiry_intents"] == 0
    assert engine.available() == 10


def test_prepared_payment_conflict_keeps_already_confirmed_expiry(order, redis_db):
    _advance(_pay(order), "UNKNOWN")
    engine = Inventory(order.reservation.ticket_type_id)
    make_due(engine, order, redis_db)
    assert expire_reservation(order.reservation_id) == "EXPIRED"
    intent = _legacy_intent(order, "PREPARED")
    before = _ledger(include_release=False)
    rid = str(order.reservation_id)
    receipt = json.loads(redis_db.hget(engine.keys[1], rid))

    assert _rebuild("--check")["payment_conflict_rejections"] == 1
    assert _rebuild("--confirm")["payment_conflict_rejections"] == 1
    assert _ledger(include_release=False) == before
    intent.refresh_from_db()
    assert intent.status == "REJECTED"
    assert json.loads(redis_db.hget(engine.keys[1], rid)) == receipt
    assert engine.available() == 10
