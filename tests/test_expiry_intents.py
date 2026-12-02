import json
from datetime import timedelta
from unittest.mock import patch
from uuid import uuid4

import pytest
from django.db import DatabaseError, connection
from django.utils import timezone

from inventory import recovery, services, tasks
from inventory.coordination import InventoryPaused
from inventory.models import InventoryControl, Reservation, ReservationExpiryIntent
from inventory.reservation_service import EXPIRY_RECOVERY_REQUIRED, expire_reservation, release_reservation
from inventory.tasks import expire_due_reservations
from orders.models import Order
from orders.release_intents import coordinate_release_intent, record_release_intent
from orders.services import create_order
from test_inventory import disable_broker_publish, expire_hold, journal_reserve, open_ticket, redis_db, wait_for_due
from test_orders import open_checkout
from test_release_intents import interrupt_release, make_due

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def due_hold(redis_db):
    ticket, buyer = open_ticket()
    engine = services.Inventory(ticket.pk)
    hold = journal_reserve(ticket, buyer, uuid4(), 2, ttl_ms=5)
    wait_for_due(engine, hold["reservation_id"])
    return engine, hold


def _intent(hold):
    return ReservationExpiryIntent.objects.get(reservation_id=hold["reservation_id"])


def _assert_applied(engine, hold, operation_id):
    rid = hold["reservation_id"]
    intent = _intent(hold)
    assert intent.pk == operation_id and intent.status == "APPLIED"
    assert Reservation.objects.get(pk=rid).status == "EXPIRED"
    observed = engine.inspect_hold(rid)
    assert observed["status"] == "EXPIRED"
    assert observed["operation_type"] == "EXPIRE"
    assert observed["operation_id"] == str(operation_id)
    assert observed["reservation_id"] == rid
    assert observed["quantity"] == hold["quantity"]
    assert observed["expires_at_ms"] == hold["expires_at_ms"]
    assert "expiry_score" not in observed
    assert engine.available() == 10


def _interrupt(engine, hold, monkeypatch, failure):
    rid = hold["reservation_id"]
    expire = services.Inventory.expire

    def fail_before(*args, **kwargs):
        assert _intent(hold).status == "DISPATCHING"
        raise services.InventoryUnavailable("Redis expiry unavailable")

    def lose_reply(*args, **kwargs):
        assert expire(*args, **kwargs)["status"] == "EXPIRED"
        raise services.InventoryUnavailable("Lost Redis expiry response")

    commit = connection.commit
    commits = 0

    def fail_confirmation_commit():
        nonlocal commits
        commits += 1
        if commits == 2:
            assert _intent(hold).status == "APPLIED"
            assert Reservation.objects.get(pk=rid).status == "EXPIRED"
            raise DatabaseError("Interrupted expiry confirmation commit")
        commit()

    with monkeypatch.context() as patch:
        if failure == "database":
            patch.setattr(connection, "commit", fail_confirmation_commit)
        else:
            patch.setattr(services.Inventory, "expire", fail_before if failure == "before-send" else lose_reply)
        with pytest.raises((DatabaseError, services.InventoryUnavailable)):
            expire_reservation(rid)

    intent = _intent(hold)
    assert intent.status == "DISPATCHING"
    assert Reservation.objects.get(pk=rid).status == "HELD"
    assert engine.available() == (8 if failure == "before-send" else 10)
    return intent.pk


def test_celery_expires_reservation_without_order_once_and_rebuilds_applied_receipt(due_hold, redis_db):
    engine, hold = due_hold
    rid = hold["reservation_id"]
    assert not Order.objects.filter(reservation_id=rid).exists()
    assert expire_due_reservations() == 1
    operation_id = _intent(hold).pk
    for _ in range(2):
        assert expire_due_reservations() == 0
        assert expire_reservation(rid) == "EXPIRED"
        assert recovery.rebuild_inventory(confirm=True)["reconciled_expiry_intents"] == 0
        _assert_applied(engine, hold, operation_id)

    redis_db.unlink(*redis_db.scan_iter(match=f"{services.PREFIX}:*"))
    assert recovery.rebuild_inventory(confirm=True)["reconciled_expiry_intents"] == 0
    _assert_applied(engine, hold, operation_id)


@pytest.mark.parametrize("failure", ["before-send", "lost-reply", "database"])
def test_uncertain_expiry_requires_recovery(due_hold, monkeypatch, failure):
    engine, hold = due_hold
    operation_id = _interrupt(engine, hold, monkeypatch, failure)
    previous = engine.available()
    for _ in range(2):
        assert expire_due_reservations() == 0
        assert expire_reservation(hold["reservation_id"]) == EXPIRY_RECOVERY_REQUIRED
        assert release_reservation(hold["reservation_id"]) == EXPIRY_RECOVERY_REQUIRED
        assert engine.available() == previous
    assert recovery.rebuild_inventory()["pending_expiry_intents"] == 1
    report = recovery.rebuild_inventory(confirm=True)
    assert report["pending_expiry_intents"] == 0 and report["reconciled_expiry_intents"] == 1
    assert report["reconciled_releases"] == 0 and report["reconciled_expiries"] == 0
    _assert_applied(engine, hold, operation_id)


def test_expiry_scan_skips_dispatching_backlog(redis_db, monkeypatch, caplog):
    ticket, buyer = open_ticket()
    engine = services.Inventory(ticket.pk)
    blocked = []
    for _ in range(2):
        hold = journal_reserve(ticket, buyer, uuid4(), 2, ttl_ms=5)
        wait_for_due(engine, hold["reservation_id"])
        intent = ReservationExpiryIntent.objects.create(reservation_id=hold["reservation_id"])
        blocked.append((hold, intent.pk))

    now = timezone.now()
    ReservationExpiryIntent.objects.filter(pk=blocked[0][1]).update(created_at=now - timedelta(seconds=120))
    healthy = journal_reserve(ticket, buyer, uuid4(), 2, ttl_ms=5)
    wait_for_due(engine, healthy["reservation_id"])
    assert all(hold["expires_at_ms"] < healthy["expires_at_ms"] for hold, _ in blocked)
    monkeypatch.setattr(tasks, "EXPIRY_BATCH_SIZE", 2)

    with (
        patch.object(tasks, "expire_reservation", wraps=expire_reservation) as process,
        patch.object(services.Inventory, "expire", autospec=True, side_effect=services.Inventory.expire) as lua,
    ):
        assert expire_due_reservations() == 1
        process.assert_called_once()
        lua.assert_called_once()
        assert str(process.call_args.args[0]) == healthy["reservation_id"]
        assert str(lua.call_args.args[1]) == healthy["reservation_id"]

    assert Reservation.objects.get(pk=healthy["reservation_id"]).status == "EXPIRED"
    assert "pending_expiry_intents=2 oldest_wait_seconds=" in caplog.text
    wait_seconds = int(caplog.records[-1].getMessage().rsplit("=", 1)[1])
    assert wait_seconds >= 120
    for hold, _ in blocked:
        assert _intent(hold).status == "DISPATCHING"
        assert engine.inspect_hold(hold["reservation_id"])["status"] == "HELD"
    assert engine.available() == 6

    assert recovery.rebuild_inventory()["pending_expiry_intents"] == 2
    report = recovery.rebuild_inventory(confirm=True)
    assert report["pending_expiry_intents"] == 0
    assert report["reconciled_expiry_intents"] == 2
    for hold, operation_id in blocked:
        _assert_applied(engine, hold, operation_id)


@pytest.mark.parametrize("data_loss", ["partial", "partial-with-applied-history", "full"])
def test_expiry_replays_from_ledger_after_data_loss(due_hold, redis_db, monkeypatch, data_loss):
    engine, hold = due_hold
    rid = hold["reservation_id"]
    if data_loss == "partial-with-applied-history":
        reservation = Reservation.objects.get(pk=rid)
        previous = journal_reserve(reservation.ticket_type, reservation.user, uuid4(), 2, ttl_ms=5)
        wait_for_due(engine, previous["reservation_id"])
        assert expire_reservation(previous["reservation_id"]) == "EXPIRED"
    preserved = redis_db.hget(engine.keys[1], rid)
    operation_id = _interrupt(engine, hold, monkeypatch, "database")
    if data_loss != "full":
        redis_db.hset(engine.keys[1], rid, preserved)
        redis_db.zadd(engine.keys[2], {rid: hold["expires_at_ms"]})
        assert engine.available() == 10
    else:
        redis_db.unlink(*redis_db.scan_iter(match=f"{services.PREFIX}:*"))
        assert engine.available() is None
    previous = engine.available()
    assert expire_reservation(rid) == EXPIRY_RECOVERY_REQUIRED
    assert engine.available() == previous
    plan = recovery.rebuild_inventory()
    assert plan["available_by_ticket_type"][engine.ticket_type_id] == 8
    assert plan["pending_expiry_intents"] == 1
    assert recovery.rebuild_inventory(confirm=True)["reconciled_expiry_intents"] == 1
    _assert_applied(engine, hold, operation_id)


@pytest.mark.parametrize("corruption", ["uuid", "operation-type", "quantity", "deadline", "stock", "index"])
def test_corrupt_expiry_receipt_keeps_both_gates_closed(due_hold, redis_db, monkeypatch, corruption):
    engine, hold = due_hold
    rid = hold["reservation_id"]
    _interrupt(engine, hold, monkeypatch, "database")
    stock, rows, expiry, _, gate = engine.keys
    changes = {
        "uuid": {"operation_id": str(uuid4())},
        "operation-type": {"operation_type": "RELEASE"},
        "quantity": {"quantity": 1},
        "deadline": {"expires_at_ms": hold["expires_at_ms"] - 1},
    }
    if corruption in changes:
        receipt = json.loads(redis_db.hget(rows, rid))
        redis_db.hset(rows, rid, json.dumps({**receipt, **changes[corruption]}))
    elif corruption == "stock":
        redis_db.set(stock, 8)
    else:
        redis_db.zadd(expiry, {rid: hold["expires_at_ms"]})
    with pytest.raises(recovery.RecoveryError):
        recovery.rebuild_inventory(confirm=True)
    assert InventoryControl.objects.get(pk=1).writes_paused
    assert redis_db.get(gate) == "rebuilding"
    assert _intent(hold).status == "DISPATCHING"
    with pytest.raises(InventoryPaused):
        engine.available()


def test_applied_expiry_with_inconsistent_stock_keeps_both_gates_closed(due_hold, redis_db):
    engine, hold = due_hold
    assert expire_reservation(hold["reservation_id"]) == "EXPIRED"
    redis_db.set(engine.keys[0], 8)
    with pytest.raises(recovery.RecoveryError, match="stock disagrees"):
        recovery.rebuild_inventory(confirm=True)
    assert InventoryControl.objects.get(pk=1).writes_paused
    assert redis_db.get(engine.keys[4]) == "rebuilding"
    assert _intent(hold).status == "APPLIED"


def test_dispatching_expiry_blocks_prepared_release(redis_db, settings, monkeypatch):
    settings.TICKET_PRICE_CURRENCY = "USD"
    ticket, buyer, purchase = open_checkout("expiry-blocks-release")
    order, _ = create_order(purchase.pk, user_id=buyer.pk)
    release = record_release_intent(order.pk, uuid4())
    engine = services.Inventory(ticket.pk)
    make_due(engine, order, redis_db)
    hold = order.reservation.request.result
    operation_id = _interrupt(engine, hold, monkeypatch, "before-send")
    assert coordinate_release_intent(release.pk).status == "PREPARED"
    assert release_reservation(order.reservation_id) == EXPIRY_RECOVERY_REQUIRED
    assert engine.available() == 8
    assert recovery.rebuild_inventory(confirm=True)["reconciled_expiry_intents"] == 1
    order.refresh_from_db()
    release.refresh_from_db()
    assert order.status == "EXPIRED"
    assert release.status == "REJECTED"
    _assert_applied(engine, hold, operation_id)


def test_legacy_expiry_receipt_still_recovers_without_a_new_intent(due_hold, redis_db):
    engine, hold = due_hold
    rid = hold["reservation_id"]
    receipt = expire_hold(engine, hold)
    receipt.pop("operation_id")
    receipt.pop("operation_type")
    redis_db.hset(engine.keys[1], rid, json.dumps(receipt))
    report = recovery.rebuild_inventory(confirm=True)
    assert report["reconciled_expiries"] == 1 and report["reconciled_expiry_intents"] == 0
    assert Reservation.objects.get(pk=rid).status == "EXPIRED"
    assert not ReservationExpiryIntent.objects.exists()
    assert engine.available() == 10


def test_inspect_live_future_hold_creates_no_expiry_intent(redis_db):
    ticket, buyer = open_ticket()
    hold = journal_reserve(ticket, buyer, uuid4(), 2)
    assert expire_reservation(hold["reservation_id"]) == "NOT_DUE"
    assert not ReservationExpiryIntent.objects.exists()
    assert services.Inventory(ticket.pk).available() == 8


def test_expiry_lua_requires_uuid_and_disallows_other_operation_id(due_hold):
    engine, hold = due_hold
    rid = hold["reservation_id"]
    assert engine._run("expire", rid) == {"status": "EXPIRY_OPERATION_REQUIRED"}
    assert engine.available() == 8
    assert expire_reservation(rid) == "EXPIRED"
    operation_id = _intent(hold).pk
    assert expire_hold(engine, hold, uuid4()) == {"status": "EXPIRY_CONFLICT"}
    assert expire_hold(engine, hold, operation_id)["operation_type"] == "EXPIRE"
    _assert_applied(engine, hold, operation_id)


def test_one_rebuild_recovers_release_and_expiry_on_same_ticket(redis_db, settings, monkeypatch):
    settings.TICKET_PRICE_CURRENCY = "USD"
    ticket, buyer, purchase = open_checkout("mixed-terminal-recovery")
    order, _ = create_order(purchase.pk, user_id=buyer.pk)
    release = record_release_intent(order.pk, uuid4())
    engine = services.Inventory(ticket.pk)
    hold = journal_reserve(ticket, buyer, uuid4(), 2, ttl_ms=5)
    wait_for_due(engine, hold["reservation_id"])
    interrupt_release(release, monkeypatch)
    expiry_id = _interrupt(engine, hold, monkeypatch, "database")

    report = recovery.rebuild_inventory(confirm=True)
    assert report["reconciled_releases"] == 1 and report["reconciled_expiry_intents"] == 1
    assert report["pending_releases"] == report["pending_expiry_intents"] == 0
    order.refresh_from_db()
    release.refresh_from_db()
    assert order.status == "CANCELLED" and order.reservation.status == "RELEASED"
    assert release.status == "APPLIED"
    assert engine.inspect_hold(order.reservation_id)["operation_id"] == str(release.pk)
    _assert_applied(engine, hold, expiry_id)
