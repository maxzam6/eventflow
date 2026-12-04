import json
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier, Event
from time import monotonic, sleep
from uuid import uuid4

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from django.db import DatabaseError, IntegrityError, connections, transaction
from django.utils import timezone
from redis import Redis
from redis.exceptions import ResponseError

from inventory import recovery, reservation_service, services
from inventory.coordination import InventoryPaused
from inventory.models import InventoryControl, Reservation, ReservationExpiryIntent
from inventory.relation_checks import EPOCH, epoch_ms
from inventory.reservation_service import EXPIRY_RECOVERY_REQUIRED, expire_reservation
from inventory.tasks import expire_due_reservations
from orders.models import Order, OrderReleaseIntent
from orders.release_intents import (
    ReleaseExpiryCompleted,
    ReleaseExpiryIncomplete,
    ReleaseIntentConflict,
    coordinate_release_intent,
    record_release_intent,
)
from orders.services import OrderError, create_order
from purchases.services import revise_purchase
from test_inventory import disable_broker_publish, inventory_redis_snapshot, journal_reserve, redis_db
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
    live = engine.inspect_hold(order.reservation_id)
    assert live["status"] == "RELEASED" and live["operation_id"] == str(intent.pk)
    assert "expiry_score" not in live


@pytest.mark.parametrize("ordinary_retry_first", [False, True])
def test_release_interruption_converges_under_recovery(pending, monkeypatch, ordinary_retry_first):
    engine, order, intent = pending
    interrupt_release(intent, monkeypatch)
    assert engine.available() == 10
    assert engine.inspect_hold(order.reservation_id)["operation_id"] == str(intent.pk)
    assert expire_reservation(order.reservation_id) == "NOT_DUE"
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="DISPATCHING")
    if ordinary_retry_first:
        assert coordinate_release_intent(intent.pk).status == "DISPATCHING"
        assert engine.available() == 10
    assert recovery.rebuild_inventory()["reconciled_releases"] == 1
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="DISPATCHING")
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 1
    assert_applied(order, intent, engine)
    assert coordinate_release_intent(intent.pk).status == "APPLIED"
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 0
    assert_applied(order, intent, engine)


def test_full_redis_inventory_loss_restores_held_baseline_before_original_retry(pending, monkeypatch, redis_db):
    engine, order, intent = pending
    interrupt_release(intent, monkeypatch)
    redis_db.unlink(*redis_db.scan_iter(match=f"{services.PREFIX}:*"))
    assert engine.available() is None
    report = recovery.rebuild_inventory()
    assert report["reconciled_releases"] == 0 and report["pending_releases"] == 1
    assert report["available_by_ticket_type"][engine.ticket_type_id] == 8
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="DISPATCHING")
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 1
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
    original = engine.inspect_hold(order.reservation_id)
    replay = engine.release(order.reservation_id, operation_id=intent.pk, **kwargs)
    decision = original["release_decision_at_ms"]
    assert type(decision) is int and 0 <= decision < kwargs["expires_at_ms"]
    assert replay["operation_id"] == str(intent.pk) and replay["release_decision_at_ms"] == decision
    assert coordinate_release_intent(intent.pk).status == "DISPATCHING"
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 1
    assert_applied(order, intent, engine)
    assert engine.inspect_hold(order.reservation_id)["release_decision_at_ms"] == decision


def test_existing_untagged_release_cannot_be_claimed(checkout, redis_db, monkeypatch):
    engine, order = checkout
    intent = record_release_intent(order.pk, uuid4())
    make_due(engine, order, redis_db)
    receipt = engine.release(order.reservation_id)
    assert receipt["status"] == "RELEASED"
    assert "release_decision_at_ms" not in receipt and "operation_id" not in receipt
    assert coordinate_release_intent(intent.pk).status == "REJECTED"
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="REJECTED")
    assert intent.rejection_reason is None
    before = inventory_redis_snapshot(redis_db)

    def unexpected_redis(*args, **kwargs):
        pytest.fail("An ordinary rejection must not dispatch or advance expiry on retry")

    monkeypatch.setattr(services.Inventory, "_run", unexpected_redis)
    assert coordinate_release_intent(intent.pk).status == "REJECTED"
    assert inventory_redis_snapshot(redis_db) == before
    assert redis_db.get(engine.keys[0]) == "10"
    assert redis_db.zscore(engine.keys[2], str(order.reservation_id)) is None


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
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="DISPATCHING")
    assert coordinate_release_intent(intent.pk).status == "DISPATCHING"
    with pytest.raises(InventoryPaused):
        engine.initialize(10)


@pytest.mark.parametrize("decision", ["missing", "deadline", "late", "string", "bool", "float", "wrong-reservation"])
def test_recovery_requires_valid_deadline_evidence_for_pending_release(pending, redis_db, monkeypatch, decision):
    engine, order, intent = pending
    interrupt_release(intent, monkeypatch)
    rid = str(order.reservation_id)
    record = json.loads(redis_db.hget(engine.keys[1], rid))
    deadline = record["expires_at_ms"]
    if decision == "missing":
        record.pop("release_decision_at_ms")
    elif decision == "wrong-reservation":
        record["reservation_id"] = str(uuid4())
    else:
        record["release_decision_at_ms"] = {
            "deadline": deadline, "late": deadline + 1, "string": str(deadline - 1),
            "bool": True, "float": float(deadline - 1),
        }[decision]
    redis_db.hset(engine.keys[1], rid, json.dumps(record))
    before = inventory_redis_snapshot(redis_db)
    message = "unproven release receipt" if decision == "wrong-reservation" else "Manual reconciliation required"

    with pytest.raises(CommandError, match=message):
        call_command("rebuild_inventory", "--check")
    assert not InventoryControl.objects.filter(pk=1, writes_paused=True).exists()
    assert not redis_db.exists(engine.keys[4])
    with pytest.raises(CommandError, match=message):
        call_command("rebuild_inventory", "--confirm")
    assert InventoryControl.objects.get(pk=1).writes_paused
    assert redis_db.get(engine.keys[4]) == "rebuilding"
    assert inventory_redis_snapshot(redis_db) == before
    assert redis_db.get(engine.keys[0]) == "10" and redis_db.zscore(engine.keys[2], rid) is None
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="DISPATCHING")


def test_recovery_preserves_applied_legacy_release_without_fabricating_time(pending, redis_db):
    engine, order, intent = pending
    assert coordinate_release_intent(intent.pk).status == "APPLIED"
    rid = str(order.reservation_id)
    receipt = json.loads(redis_db.hget(engine.keys[1], rid))
    receipt.pop("release_decision_at_ms")
    redis_db.hset(engine.keys[1], rid, json.dumps(receipt))
    assert recovery.rebuild_inventory()["pending_releases"] == 0
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 0
    assert_applied(order, intent, engine)
    assert "release_decision_at_ms" not in engine.inspect_hold(rid)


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
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="DISPATCHING")
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 1
    assert_applied(order, intent, engine)


def test_pending_intent_blocks_supersession(pending):
    _, order, intent = pending
    latest, _ = revise_purchase(order.purchase_request_id, user_id=order.reservation.user_id, idempotency_key=uuid4())
    with pytest.raises(OrderError, match="ACTIVE_ORDER_EXISTS"):
        create_order(latest.pk, user_id=order.reservation.user_id)
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="PREPARED")


def make_due(engine, order, redis):
    return _set_test_deadline(engine, order, redis, offset_ms=0)


def _set_test_deadline(engine, order, redis, *, offset_ms):
    reservation = order.reservation
    seconds, micros = redis.time()
    deadline_ms = seconds * 1000 + micros // 1000 + offset_ms
    request = reservation.request
    request.result = {**request.result, "expires_at_ms": deadline_ms}
    request.save(update_fields=["result"])
    Reservation.objects.filter(pk=reservation.pk).update(expires_at=EPOCH + timedelta(milliseconds=deadline_ms))
    rid = str(reservation.pk)
    redis.hset(engine.keys[1], rid, json.dumps(request.result))
    redis.zadd(engine.keys[2], {rid: deadline_ms})
    envelope = json.loads(redis.hget(engine.keys[3], str(request.pk)))
    envelope["result"] = json.dumps(request.result)
    redis.hset(engine.keys[3], str(request.pk), json.dumps(envelope))
    return deadline_ms


@pytest.mark.parametrize(("expiry_first", "due"), [(False, False), (True, True), (False, True)])
def test_release_and_expiry_compete_for_one_terminal_transition(pending, redis_db, monkeypatch, expiry_first, due):
    engine, order, intent = pending
    if due:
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
                try:
                    result = coordinate_release_intent(intent.pk).status
                except ReleaseExpiryIncomplete as error:
                    result = error.status
            return db.connection.info.backend_pid, result
        finally:
            db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(worker, expiry_first)
        second = pool.submit(worker, not expiry_first, second=True)
        pid1, result1 = first.result(15)
        pid2, result2 = second.result(15)
        assert pid1 != pid2
    if not due:
        assert (result1, result2) == ("APPLIED", "RELEASED")
        assert_applied(order, intent, engine)
        assert not ReservationExpiryIntent.objects.filter(reservation_id=order.reservation_id).exists()
        return
    if expiry_first:
        assert (result1, result2) == ("EXPIRED", "REJECTED")
    else:
        assert (result1, result2) in {
            ("EXPIRED", "EXPIRED"),
            ("EXPIRED", EXPIRY_RECOVERY_REQUIRED),
            (EXPIRY_RECOVERY_REQUIRED, "EXPIRED"),
        }
    _assert_expired(order, intent, engine)


def _assert_expired(order, intent, engine, *, tagged=True):
    assert_state(order, intent, reservation="EXPIRED", order_status="EXPIRED", intent_status="REJECTED")
    expiry_intents = ReservationExpiryIntent.objects.filter(reservation_id=order.reservation_id)
    live = engine.inspect_hold(order.reservation_id)
    assert live["status"] == "EXPIRED" and "expiry_score" not in live
    if tagged:
        expiry = expiry_intents.get()
        assert expiry.status == "APPLIED"
        assert live["operation_type"] == "EXPIRE" and live["operation_id"] == str(expiry.pk)
    else:
        assert not expiry_intents.exists()
        assert "operation_id" not in live
    assert engine.available() == 10


def test_release_before_hold_deadline_ignores_order_payment_deadline(pending):
    engine, order, intent = pending
    now = timezone.now()
    Order.objects.filter(pk=order.pk).update(
        created_at=now - timedelta(minutes=2), expires_at=now - timedelta(minutes=1),
    )
    live = engine.inspect_hold(order.reservation_id)
    assert live["now_ms"] < live["expires_at_ms"]
    assert coordinate_release_intent(intent.pk).status == "APPLIED"
    assert_applied(order, intent, engine)
    assert "expiry_score" not in engine.inspect_hold(order.reservation_id)


@pytest.mark.parametrize("at_deadline", [True, False])
def test_tagged_lua_release_at_or_after_deadline_does_not_write(pending, redis_db, at_deadline):
    engine, order, intent = pending
    deadline = _set_test_deadline(engine, order, redis_db, offset_ms=0 if at_deadline else -1)
    before = inventory_redis_snapshot(redis_db)
    rid = str(order.reservation_id)
    if at_deadline:
        # Pin TIME to this millisecond while executing the real script and Redis commands.
        fixed_time = """
        local redis_call = redis.call
        local redis = {call = function(command, ...)
            if command == 'TIME' then
                local deadline = tonumber(ARGV[5])
                return {math.floor(deadline / 1000), (deadline % 1000) * 1000}
            end
            return redis_call(command, ...)
        end}
        """
        receipt = json.loads(redis_db.eval(
            fixed_time + services.SCRIPT, len(engine.keys), *engine.keys, "release",
            rid, str(intent.pk), order.reservation.quantity, deadline,
        ))
        assert receipt["now_ms"] == deadline
    else:
        receipt = engine.release(
            rid, operation_id=intent.pk, quantity=order.reservation.quantity, expires_at_ms=deadline,
        )
        assert receipt["now_ms"] > deadline
    assert receipt == {
        "status": "DEADLINE_PASSED", "reservation_id": rid, "quantity": order.reservation.quantity,
        "expires_at_ms": deadline, "expiry_score": deadline, "now_ms": receipt["now_ms"],
    }
    assert inventory_redis_snapshot(redis_db) == before
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="PREPARED")


def test_due_release_commits_rejection_and_unlocks_before_expiry(pending, redis_db, monkeypatch):
    engine, order, intent = pending
    make_due(engine, order, redis_db)
    before = inventory_redis_snapshot(redis_db)
    called = []

    def verify_handoff(reservation_id, *, using):
        called.append(reservation_id)
        assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="REJECTED")
        assert intent.rejection_reason == "DEADLINE_PASSED"
        assert connections[using].get_autocommit()
        with connections[using].cursor() as cursor:
            cursor.execute("SELECT mode FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()")
            assert cursor.fetchall() == []
        assert inventory_redis_snapshot(redis_db) == before
        return expire_reservation(reservation_id, using=using)

    monkeypatch.setattr(reservation_service, "expire_reservation", verify_handoff)
    result = coordinate_release_intent(intent.pk)
    assert isinstance(result, ReleaseExpiryCompleted)
    assert result.status == "EXPIRED" and result.intent.pk == intent.pk
    _assert_expired(order, intent, engine)
    after = inventory_redis_snapshot(redis_db)
    assert coordinate_release_intent(intent.pk) == result
    assert expire_reservation(order.reservation_id) == "EXPIRED"
    assert called == [order.reservation_id]
    assert inventory_redis_snapshot(redis_db) == after
    _assert_expired(order, intent, engine)
    Order.objects.filter(pk=order.pk).update(status="PENDING_PAYMENT")
    with pytest.raises(ReleaseExpiryIncomplete) as mismatch:
        coordinate_release_intent(intent.pk)
    assert mismatch.value.status == "PENDING_PAYMENT"
    assert inventory_redis_snapshot(redis_db) == after


def test_unverified_deadline_reply_leaves_dispatching_for_recovery(pending, redis_db, monkeypatch):
    engine, order, intent = pending
    make_due(engine, order, redis_db)
    before = inventory_redis_snapshot(redis_db)
    release = services.Inventory.release

    def corrupt_reply(*args, **kwargs):
        reply = release(*args, **kwargs)
        return {**reply, "reservation_id": str(uuid4())}

    monkeypatch.setattr(services.Inventory, "release", corrupt_reply)
    with pytest.raises(ReleaseIntentConflict, match="receipt disagrees"):
        coordinate_release_intent(intent.pk)
    assert inventory_redis_snapshot(redis_db) == before
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="DISPATCHING")
    assert not ReservationExpiryIntent.objects.filter(reservation_id=order.reservation_id).exists()
    recovery.rebuild_inventory(confirm=True)
    _assert_expired(order, intent, engine, tagged=False)


@pytest.mark.parametrize("failure", ["before-expiry", "uncertain-status", "lost-expiry-reply", "expiry-db-failure"])
def test_expiry_handoff_failure_preserves_rejection_and_recovers(pending, redis_db, monkeypatch, failure):
    engine, order, intent = pending
    make_due(engine, order, redis_db)
    expire = services.Inventory.expire

    def fail_before(*args, **kwargs):
        raise services.InventoryUnavailable("Redis unavailable before expiry intent")

    def uncertain(*args, **kwargs):
        return {"status": "NOT_DUE"}

    def lose_reply(*args, **kwargs):
        assert expire(*args, **kwargs)["status"] == "EXPIRED"
        raise services.InventoryUnavailable("Lost expiry response")

    def fail_confirmation(*args, **kwargs):
        raise DatabaseError("Expiry confirmation rolled back")

    with monkeypatch.context() as patch:
        if failure == "before-expiry":
            patch.setattr(services.Inventory, "inspect_hold", fail_before)
            error = services.InventoryUnavailable
        elif failure == "uncertain-status":
            patch.setattr(services.Inventory, "expire", uncertain)
            error = ReleaseExpiryIncomplete
        elif failure == "lost-expiry-reply":
            patch.setattr(services.Inventory, "expire", lose_reply)
            error = services.InventoryUnavailable
        else:
            patch.setattr(reservation_service, "expire_orders", fail_confirmation)
            error = DatabaseError
        with pytest.raises(error) as raised:
            coordinate_release_intent(intent.pk)
    if failure == "uncertain-status":
        assert raised.value.status == EXPIRY_RECOVERY_REQUIRED

    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="REJECTED")
    expiry = ReservationExpiryIntent.objects.filter(reservation_id=order.reservation_id).first()
    if failure == "before-expiry":
        assert expiry is None
    else:
        assert expiry.status == "DISPATCHING"
    live = engine.inspect_hold(order.reservation_id)
    if failure in ("lost-expiry-reply", "expiry-db-failure"):
        assert live["status"] == "EXPIRED" and live["operation_id"] == str(expiry.pk)
        assert engine.available() == 10
    else:
        assert live["status"] == "HELD" and "operation_id" not in live
        assert engine.available() == 8
    assert intent.rejection_reason == "DEADLINE_PASSED"
    before_retry = inventory_redis_snapshot(redis_db)

    def unexpected_release(*args, **kwargs):
        pytest.fail("Retry must never rerun a rejected release")

    monkeypatch.setattr(services.Inventory, "release", unexpected_release)
    if expiry is None:
        assert coordinate_release_intent(intent.pk).status == "EXPIRED"
        _assert_expired(order, intent, engine)
        assert record_release_intent(order.pk, intent.pk).pk == intent.pk
        return

    with pytest.raises(ReleaseExpiryIncomplete) as incomplete:
        coordinate_release_intent(intent.pk)
    assert incomplete.value.status == EXPIRY_RECOVERY_REQUIRED
    assert inventory_redis_snapshot(redis_db) == before_retry
    if failure == "expiry-db-failure":
        redis_db.unlink(*redis_db.scan_iter(match=f"{services.PREFIX}:*"))
        assert engine.available() is None
    report = recovery.rebuild_inventory(confirm=True)
    assert report["reconciled_releases"] == 0
    assert report["reconciled_expiry_intents"] == int(expiry is not None)
    _assert_expired(order, intent, engine)
    assert engine.inspect_hold(order.reservation_id)["operation_id"] == str(expiry.pk)
    assert coordinate_release_intent(intent.pk).status == "EXPIRED"
    assert OrderReleaseIntent.objects.filter(order=order).count() == 1


@pytest.mark.parametrize("beat", [False, True])
def test_deadline_retry_competes_with_another_expiry_actor(pending, redis_db, monkeypatch, beat):
    engine, order, intent = pending
    make_due(engine, order, redis_db)
    reached_handoff = Barrier(2)
    actual_expire = services.Inventory.expire
    credited = []

    def stop_handoff(*args, **kwargs):
        raise services.InventoryUnavailable("Interrupted before expiry starts")

    def credit_once(instance, reservation_id, **kwargs):
        credited.append(kwargs["operation_id"])
        return actual_expire(instance, reservation_id, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(reservation_service, "expire_reservation", stop_handoff)
        with pytest.raises(services.InventoryUnavailable):
            coordinate_release_intent(intent.pk)

    def unexpected_release(*args, **kwargs):
        pytest.fail("Deadline rejection cannot dispatch again")

    monkeypatch.setattr(services.Inventory, "release", unexpected_release)
    monkeypatch.setattr(services.Inventory, "expire", credit_once)

    def worker(*, scan):
        db = connections["default"]
        try:
            db.ensure_connection()
            reached_handoff.wait(10)
            try:
                result = expire_due_reservations() if scan else coordinate_release_intent(intent.pk).status
            except ReleaseExpiryIncomplete as error:
                result = error.status
            return db.connection.info.backend_pid, result
        finally:
            db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(worker, scan=False)
        second = pool.submit(worker, scan=beat)
        pid1, result1 = first.result(15)
        pid2, result2 = second.result(15)
    assert pid1 != pid2
    assert result1 in ("EXPIRED", EXPIRY_RECOVERY_REQUIRED)
    if beat:
        assert result2 in (0, 1)
    else:
        assert result2 in ("EXPIRED", EXPIRY_RECOVERY_REQUIRED)
    _assert_expired(order, intent, engine)
    assert credited == [ReservationExpiryIntent.objects.get(reservation_id=order.reservation_id).pk]
    assert OrderReleaseIntent.objects.filter(order=order).count() == 1
    assert intent.rejection_reason == "DEADLINE_PASSED"
    assert coordinate_release_intent(intent.pk).status == "EXPIRED"


def test_rolled_back_rejection_does_not_start_expiry(pending, redis_db, monkeypatch):
    engine, order, intent = pending
    make_due(engine, order, redis_db)
    before = inventory_redis_snapshot(redis_db)
    db = connections["default"]
    commit = db.commit

    def fail_rejection_commit():
        if OrderReleaseIntent.objects.get(pk=intent.pk).status == "REJECTED":
            raise DatabaseError("Rejection commit failed")
        commit()

    def unexpected_expiry(*args, **kwargs):
        pytest.fail("Expiry must not run before rejection commits")

    with monkeypatch.context() as patch:
        patch.setattr(db, "commit", fail_rejection_commit)
        patch.setattr(reservation_service, "expire_reservation", unexpected_expiry)
        with pytest.raises(DatabaseError, match="Rejection commit failed"):
            coordinate_release_intent(intent.pk)
    assert inventory_redis_snapshot(redis_db) == before
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="DISPATCHING")
    assert not ReservationExpiryIntent.objects.filter(reservation_id=order.reservation_id).exists()
    recovery.rebuild_inventory(confirm=True)
    _assert_expired(order, intent, engine, tagged=False)


def test_recovery_release_crossing_deadline_leaves_gates_closed(pending, redis_db, monkeypatch):
    engine, order, intent = pending
    deadline = make_due(engine, order, redis_db)
    OrderReleaseIntent.objects.filter(pk=intent.pk).update(status="DISPATCHING")
    before = inventory_redis_snapshot(redis_db)

    def time_before_deadline(_):
        # Model a recovery plan sampled one millisecond before the real Lua check.
        seconds, millis = divmod(deadline - 1, 1000)
        return seconds, millis * 1000

    with monkeypatch.context() as patch:
        patch.setattr(Redis, "time", time_before_deadline)
        with pytest.raises(recovery.RecoveryError, match="deadline passed during replay"):
            recovery.rebuild_inventory(confirm=True)
    assert inventory_redis_snapshot(redis_db) == before
    assert InventoryControl.objects.get(pk=1).writes_paused
    assert redis_db.get(engine.keys[4]) == "rebuilding"
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="DISPATCHING")
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 0
    _assert_expired(order, intent, engine, tagged=False)


def test_release_response_lost_before_deadline_can_recover_after_deadline(pending, redis_db, monkeypatch):
    engine, order, intent = pending
    deadline = _set_test_deadline(engine, order, redis_db, offset_ms=2_000)
    release = services.Inventory.release

    def lose_reply(*args, **kwargs):
        receipt = release(*args, **kwargs)
        assert receipt["status"] == "RELEASED" and receipt["operation_id"] == str(intent.pk)
        raise services.InventoryUnavailable("Lost release response")

    with monkeypatch.context() as patch:
        patch.setattr(services.Inventory, "release", lose_reply)
        with pytest.raises(services.InventoryUnavailable, match="Lost release response"):
            coordinate_release_intent(intent.pk)
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="DISPATCHING")
    assert engine.available() == 10

    timeout = monotonic() + 5
    while engine.inspect_hold(order.reservation_id)["now_ms"] < deadline:
        assert monotonic() < timeout
        sleep(0.02)
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 1
    assert_applied(order, intent, engine)
    assert not ReservationExpiryIntent.objects.filter(reservation_id=order.reservation_id).exists()


def test_partial_redis_rollback_cannot_double_credit_on_direct_retry(pending, redis_db, monkeypatch):
    engine, order, intent = pending
    rid = str(order.reservation_id)
    original_hash = redis_db.hget(engine.keys[1], rid)
    original_score = redis_db.zscore(engine.keys[2], rid)
    interrupt_release(intent, monkeypatch)
    redis_db.hset(engine.keys[1], rid, original_hash)
    redis_db.zadd(engine.keys[2], {rid: original_score})
    assert engine.available() == 10
    assert engine.inspect_hold(rid)["status"] == "HELD"

    assert coordinate_release_intent(intent.pk).status == "DISPATCHING"
    assert expire_reservation(rid) == "NOT_DUE"
    assert engine.available() == 10
    assert_state(order, intent, reservation="HELD", order_status="PENDING_PAYMENT", intent_status="DISPATCHING")
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 1
    assert_applied(order, intent, engine)
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 0
    assert_applied(order, intent, engine)


@pytest.mark.parametrize("status", ["PENDING_PAYMENT", "RECONCILING"])
def test_interrupted_expiry_synchronizes_order_and_rejects_intent(pending, redis_db, monkeypatch, status):
    engine, order, intent = pending
    Order.objects.filter(pk=order.pk).update(status=status)
    make_due(engine, order, redis_db)

    def fail(*args):
        raise DatabaseError("Expired before PostgreSQL commit")

    with monkeypatch.context() as patch:
        patch.setattr(reservation_service, "expire_orders", fail)
        with pytest.raises(DatabaseError, match="Expired before PostgreSQL commit"):
            expire_reservation(order.reservation_id)
    assert engine.available() == 10
    assert_state(order, intent, reservation="HELD", order_status=status, intent_status="PREPARED")
    assert expire_reservation(order.reservation_id) == "EXPIRY_RECOVERY_REQUIRED"
    assert engine.available() == 10
    assert recovery.rebuild_inventory(confirm=True)["reconciled_expiry_intents"] == 1
    assert expire_reservation(order.reservation_id) == "EXPIRED"
    assert engine.available() == 10
    expected = "EXPIRED" if status == "PENDING_PAYMENT" else status
    assert_state(order, intent, reservation="EXPIRED", order_status=expected, intent_status="REJECTED")


def test_operation_id_and_order_are_both_unique_in_postgresql(pending):
    _, order, intent = pending
    _, buyer, purchase = open_checkout("release-intent-duplicate")
    other, _ = create_order(purchase.pk, user_id=buyer.pk)
    for order_id, operation_id in [(order.pk, uuid4()), (other.pk, intent.pk)]:
        with pytest.raises(IntegrityError), transaction.atomic():
            OrderReleaseIntent.objects.create(order_id=order_id, operation_id=operation_id)


@pytest.mark.parametrize("lost_reply", [False, True])
def test_redis_gate_opens_last_and_failure_reinstates_both_gates(pending, redis_db, monkeypatch, lost_reply):
    engine, order, intent = pending
    interrupt_release(intent, monkeypatch)
    evaluate = Redis.eval

    def fail_open(client, script, numkeys, *args):
        if script != recovery.OPEN_WRITES:
            return evaluate(client, script, numkeys, *args)
        assert not InventoryControl.objects.get(pk=1).writes_paused
        assert redis_db.get(engine.keys[4]) == "rebuilding"
        with pytest.raises(InventoryPaused):
            engine.release(order.reservation_id)
        with pytest.raises(ResponseError, match="Inventory keys disagree"):
            keys = [*engine.keys[:-1], f"{services.PREFIX}:different-gate"]
            evaluate(redis_db, services.SCRIPT, len(keys), *keys, "release", str(order.reservation_id))
        if lost_reply:
            assert evaluate(client, script, numkeys, *args) == 1
        raise recovery.RecoveryError("Injected gate failure")

    with monkeypatch.context() as patch:
        patch.setattr(Redis, "eval", fail_open)
        with pytest.raises(recovery.RecoveryError, match="Injected gate failure"):
            recovery.rebuild_inventory(confirm=True)
    assert InventoryControl.objects.get(pk=1).writes_paused
    assert redis_db.get(engine.keys[4]) == "rebuilding"
    with pytest.raises(InventoryPaused):
        engine.initialize(10)
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 0
    assert_applied(order, intent, engine)


def test_recovery_can_replay_if_released_stock_was_already_sold(pending, monkeypatch):
    engine, order, intent = pending
    interrupt_release(intent, monkeypatch)
    ticket = order.reservation.ticket_type
    buyer = order.reservation.user
    another = journal_reserve(ticket, buyer, uuid4(), 10)
    assert another["status"] == "HELD"
    assert engine.available() == 0
    assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 1
    assert_state(order, intent, reservation="RELEASED", order_status="CANCELLED", intent_status="APPLIED")
    assert engine.available() == 0
    assert engine.inspect_hold(order.reservation_id)["operation_id"] == str(intent.pk)
    assert engine.inspect_hold(another["reservation_id"])["status"] == "HELD"
