import json
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Event
from uuid import uuid4

import pytest
from django.db import DatabaseError, connections

from inventory import recovery, services
from inventory.coordination import InventoryPaused
from inventory.models import InventoryControl, Reservation
from inventory.relation_checks import EPOCH, epoch_ms
from inventory.reservation_service import expire_reservation
from orders.models import Order, OrderReleaseIntent
from orders.release_intents import ReleaseIntentConflict, coordinate_release_intent, record_release_intent
from orders.services import OrderError, create_order
from purchases.services import revise_purchase
from test_inventory import disable_broker_publish, redis_db
from test_orders import open_checkout

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def checkout(redis_db, settings):
    settings.TICKET_PRICE_CURRENCY = "USD"
    ticket, buyer, purchase = open_checkout("release-intent")
    order, _ = create_order(purchase.pk, user_id=buyer.pk)
    return services.Inventory(ticket.pk), order


@pytest.fixture
def pending(checkout):
    engine, order = checkout
    return engine, order, record_release_intent(order.pk, uuid4())


def interrupt_release(intent, monkeypatch):
    def interrupt(*args, **kwargs):
        raise DatabaseError("Interrupted after Redis release")

    with monkeypatch.context() as patch:
        patch.setattr(Order, "save", interrupt)
        with pytest.raises(DatabaseError, match="Interrupted after Redis release"):
            coordinate_release_intent(intent.pk)


def assert_state(order, intent, *, reservation, order_status, intent_status):
    order.refresh_from_db()
    intent.refresh_from_db()
    assert (order.reservation.status, order.status, intent.status) == (reservation, order_status, intent_status)


def assert_applied(order, intent, engine):
    assert_state(order, intent, reservation="RELEASED", order_status="CANCELLED", intent_status="APPLIED")
    assert engine.available() == 10
    assert engine.inspect_hold(order.reservation_id)["operation_id"] == str(intent.pk)


@pytest.mark.parametrize("recovery_first", [False, True])
def test_release_interruption_converges_in_either_order(pending, monkeypatch, recovery_first):
    engine, order, intent = pending
    interrupt_release(intent, monkeypatch)
    assert engine.available() == 10
    assert engine.inspect_hold(order.reservation_id)["operation_id"] == str(intent.pk)
    assert expire_reservation(order.reservation_id) == "RELEASED"
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="PENDING")
    if recovery_first:
        assert recovery.rebuild_inventory()["reconciled_releases"] == 1
        assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="PENDING")
        assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 1
    else:
        assert coordinate_release_intent(intent.pk).status == "APPLIED"
    assert_applied(order, intent, engine)
    assert coordinate_release_intent(intent.pk).status == "APPLIED"
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 0
    assert_applied(order, intent, engine)


def test_full_redis_inventory_loss_restores_held_baseline_before_original_retry(pending, monkeypatch, redis_db):
    engine, order, intent = pending
    interrupt_release(intent, monkeypatch)
    redis_db.unlink(*redis_db.scan_iter(match=f"{services.PREFIX}:*"))
    assert engine.available() is None
    report = recovery.rebuild_inventory(confirm=True)
    assert report["reconciled_releases"] == 0 and report["pending_releases"] == 1
    assert engine.available() == 8
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="PENDING")
    assert "operation_id" not in engine.inspect_hold(order.reservation_id)
    assert coordinate_release_intent(intent.pk).status == "APPLIED"
    assert_applied(order, intent, engine)

    redis_db.unlink(*redis_db.scan_iter(match=f"{services.PREFIX}:*"))
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 0
    assert_applied(order, intent, engine)


def test_repeated_operation_cannot_claim_or_credit_another_receipt(pending, monkeypatch):
    engine, order, intent = pending
    assert record_release_intent(order.pk, intent.pk) == intent
    with pytest.raises(ReleaseIntentConflict):
        record_release_intent(order.pk, uuid4())
    interrupt_release(intent, monkeypatch)
    kwargs = {"quantity": order.reservation.quantity, "expires_at_ms": epoch_ms(order.reservation.expires_at)}
    assert engine.release(order.reservation_id, operation_id=uuid4(), **kwargs) == {"status": "RELEASE_CONFLICT"}
    assert engine.release(order.reservation_id, operation_id=intent.pk, **kwargs)["operation_id"] == str(intent.pk)
    assert coordinate_release_intent(intent.pk).status == "APPLIED"
    assert_applied(order, intent, engine)


def test_existing_untagged_release_cannot_be_claimed(checkout):
    engine, order = checkout
    intent = record_release_intent(order.pk, uuid4())
    assert engine.release(order.reservation_id)["status"] == "RELEASED"
    assert coordinate_release_intent(intent.pk).status == "REJECTED"
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="REJECTED")
    assert engine.available() == 10


@pytest.mark.parametrize("corruption", ["wrong-operation", "missing-operation", "expiry-member", "stock", "missing-request"])
def test_unproven_release_cannot_open_recovery_gate(pending, redis_db, monkeypatch, corruption):
    engine, order, intent = pending
    interrupt_release(intent, monkeypatch)
    rid = str(order.reservation_id)
    stock, reservations, expiry, requests, gate = engine.keys
    record = json.loads(redis_db.hget(reservations, rid))
    if corruption == "wrong-operation":
        record["operation_id"] = str(uuid4())
        redis_db.hset(reservations, rid, json.dumps(record))
    elif corruption == "missing-operation":
        record.pop("operation_id")
        redis_db.hset(reservations, rid, json.dumps(record))
    elif corruption == "expiry-member":
        redis_db.zadd(expiry, {rid: record["expires_at_ms"]})
    elif corruption == "stock":
        redis_db.set(stock, 8)
    else:
        redis_db.hdel(requests, str(order.reservation.request_id))
    with pytest.raises(recovery.RecoveryError):
        recovery.rebuild_inventory(confirm=True)
    assert redis_db.get(gate) == "rebuilding"
    assert InventoryControl.objects.get(pk=1).writes_paused
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="PENDING")
    with pytest.raises(InventoryPaused):
        coordinate_release_intent(intent.pk)


def test_recovery_verification_failure_can_be_retried_with_same_operation(pending, redis_db, monkeypatch):
    engine, order, intent = pending
    interrupt_release(intent, monkeypatch)

    def fail(*args):
        raise recovery.RecoveryError("Injected verification failure")

    with monkeypatch.context() as patch:
        patch.setattr(recovery, "_verify_plan", fail)
        with pytest.raises(recovery.RecoveryError, match="Injected verification failure"):
            recovery.rebuild_inventory(confirm=True)
    assert InventoryControl.objects.get(pk=1).writes_paused
    assert redis_db.get(engine.keys[4]) == "rebuilding"
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="PENDING")
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 1
    assert_applied(order, intent, engine)


def test_pending_intent_blocks_supersession(pending):
    _, order, intent = pending
    latest, _ = revise_purchase(order.purchase_request_id, user_id=order.reservation.user_id, idempotency_key=uuid4())
    with pytest.raises(OrderError, match="ACTIVE_ORDER_EXISTS"):
        create_order(latest.pk, user_id=order.reservation.user_id)
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="PENDING")


def make_due(engine, order, redis):
    # Advance this fixture to its deadline in both ledgers without sleeping.
    reservation = order.reservation
    seconds, micros = redis.time()
    now_ms = seconds * 1000 + micros // 1000
    request = reservation.request
    request.result = {**request.result, "expires_at_ms": now_ms}
    request.save(update_fields=["result"])
    Reservation.objects.filter(pk=reservation.pk).update(expires_at=EPOCH + timedelta(milliseconds=now_ms))
    rid = str(reservation.pk)
    redis.hset(engine.keys[1], rid, json.dumps(request.result))
    redis.zadd(engine.keys[2], {rid: now_ms})
    envelope = json.loads(redis.hget(engine.keys[3], str(request.pk)))
    envelope["result"] = json.dumps(request.result)
    redis.hset(engine.keys[3], str(request.pk), json.dumps(envelope))


@pytest.mark.parametrize("expiry_first", [False, True])
def test_release_and_expiry_compete_for_one_terminal_transition(pending, redis_db, monkeypatch, expiry_first):
    engine, order, intent = pending
    make_due(engine, order, redis_db)
    first_redis_write = Event()
    second_started = Event()
    method = "expire" if expiry_first else "release"
    original = getattr(services.Inventory, method)

    def pause_first(instance, *args, **kwargs):
        result = original(instance, *args, **kwargs)
        first_redis_write.set()
        assert second_started.wait(10)
        return result

    monkeypatch.setattr(services.Inventory, method, pause_first)

    def worker(expiry, *, second=False):
        db = connections["default"]
        try:
            db.ensure_connection()
            if second:
                assert first_redis_write.wait(10)
                second_started.set()
            if expiry:
                result = expire_reservation(order.reservation_id)
            else:
                result = coordinate_release_intent(intent.pk).status
            return db.connection.info.backend_pid, result
        finally:
            db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(worker, expiry_first)
        second = pool.submit(worker, not expiry_first, second=True)
        pid1, result1 = first.result(15)
        pid2, result2 = second.result(15)
        assert pid1 != pid2
    if expiry_first:
        assert (result1, result2) == ("EXPIRED", "REJECTED")
        assert_state(order, intent, reservation="EXPIRED", order_status="PENDING_PAYMENT", intent_status="REJECTED")
        assert engine.available() == 10
    else:
        assert (result1, result2) == ("APPLIED", "RELEASED")
        assert_applied(order, intent, engine)
