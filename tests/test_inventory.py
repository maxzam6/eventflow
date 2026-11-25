import json
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from time import monotonic, sleep
from uuid import UUID, uuid4

import pytest
from django.contrib.auth import get_user_model
from django.db import transaction
from django.utils import timezone
from redis import Redis

from events.models import Event
from inventory import services
from inventory.models import Reservation, TicketType
from inventory.recovery import prepare_rebuild
from inventory.signals import initialize_ticket_type


@pytest.fixture
def redis_db(monkeypatch, settings):
    prefix = f"eventflow:test:inventory:{uuid4().hex}"
    monkeypatch.setattr(services, "PREFIX", prefix)
    settings.INVENTORY_REDIS_TIMEOUT = 5
    with Redis.from_url(settings.INVENTORY_REDIS_URL, decode_responses=True) as conn:
        conn.ping()
        try:
            yield conn
        finally:
            keys = list(conn.scan_iter(match=f"{prefix}:*"))
            if keys:
                conn.unlink(*keys)


@pytest.fixture
def engine(redis_db):
    return services.Inventory(1)


def reserve(engine, *, quantity=1, request_id=None, ttl_ms=60_000):
    return engine.reserve(request_id or uuid4(), user_id=1, quantity=quantity, ttl_ms=ttl_ms)


def test_initial_inventory_and_idempotent_initialization(engine):
    assert engine.available() is None
    assert reserve(engine)["status"] == "NOT_INITIALIZED"
    assert engine.initialize(10) == {"status": "INITIALIZED", "available": 10}
    assert engine.available() == 10
    assert reserve(engine, quantity=2)["status"] == "HELD"
    assert engine.initialize(100) == {"status": "ALREADY_INITIALIZED", "available": 8}
    assert engine.available() == 8


@pytest.mark.parametrize("quantity", [0, -1, 1.5, True, "2", 2**31])
def test_invalid_quantity_does_not_change_stock(engine, quantity):
    engine.initialize(10)
    assert reserve(engine, quantity=quantity)["status"] == "INVALID_QUANTITY"
    assert engine.available() == 10


@pytest.mark.parametrize("quantity", [1, 4])
def test_reserve_decrements_stock_and_indexes_deadline(engine, redis_db, quantity):
    engine.initialize(10)
    result = reserve(engine, quantity=quantity)
    assert result["status"] == "HELD"
    assert str(UUID(result["reservation_id"])) == result["reservation_id"]
    assert result["quantity"] == quantity
    assert result["available"] == engine.available() == 10 - quantity
    assert redis_db.zscore(engine.keys[2], result["reservation_id"]) == result["expires_at_ms"]


def test_insufficient_stock_is_replayed_after_stock_returns(engine):
    engine.initialize(2)
    held = reserve(engine, quantity=2)
    request_id = uuid4()
    rejected = reserve(engine, request_id=request_id)
    assert rejected == {"status": "INSUFFICIENT_STOCK", "available": 0}
    engine.release(held["reservation_id"])
    assert reserve(engine, request_id=request_id) == rejected
    assert engine.available() == 2


def test_replay_returns_original_reservation_after_release(engine):
    engine.initialize(10)
    request_id = uuid4()
    held = reserve(engine, request_id=request_id, quantity=2)
    assert reserve(engine, request_id=request_id, quantity=2) == held
    assert reserve(engine, request_id=request_id, quantity=1)["status"] == "IDEMPOTENCY_CONFLICT"
    assert engine.available() == 8
    engine.release(held["reservation_id"])
    assert reserve(engine, request_id=request_id, quantity=2) == held
    assert engine.available() == 10


@pytest.mark.parametrize("same_request, count, expected", [(False, 100, 10), (True, 16, 1)])
def test_concurrent_reservations_never_oversell_or_duplicate(engine, same_request, count, expected):
    engine.initialize(10)
    barrier = Barrier(count, timeout=15)
    shared_request = uuid4()

    def join(_):
        request_id = shared_request if same_request else uuid4()
        barrier.wait()
        return reserve(engine, request_id=request_id)

    with ThreadPoolExecutor(max_workers=count) as executor:
        results = list(executor.map(join, range(count)))
    held = [result for result in results if result["status"] == "HELD"]
    assert len(held) == (count if same_request else expected)
    assert len({result["reservation_id"] for result in held}) == expected
    assert sum(result["status"] == "INSUFFICIENT_STOCK" for result in results) == count - len(held)
    assert engine.available() == 10 - expected


def test_release_only_restores_once_and_removes_expiry(engine, redis_db):
    engine.initialize(10)
    held = reserve(engine, quantity=3)
    ticket = held["reservation_id"]
    released = engine.release(ticket)
    assert released["status"] == "RELEASED"
    assert engine.release(ticket) == released
    assert engine.expire(ticket) == released
    assert engine.available() == 10
    assert redis_db.zscore(engine.keys[2], ticket) is None


def test_expire_waits_for_redis_deadline_and_only_restores_once(engine, redis_db):
    engine.initialize(10)
    later = reserve(engine)
    held = reserve(engine, quantity=3, ttl_ms=500)
    ticket = held["reservation_id"]
    assert engine.expire(later["reservation_id"]) == {"status": "NOT_DUE"}
    deadline = monotonic() + 4
    while not engine.due_reservation_ids(limit=1) and monotonic() < deadline:
        sleep(0.025)
    assert engine.due_reservation_ids(limit=1) == [ticket]
    expired = engine.expire(ticket)
    assert expired["status"] == "EXPIRED"
    assert engine.expire(ticket) == expired
    assert engine.release(ticket) == expired
    assert engine.available() == 9
    assert redis_db.zscore(engine.keys[2], ticket) is None


def test_consumed_reservation_never_restores_stock(engine, redis_db):
    engine.initialize(10)
    held = reserve(engine, quantity=2, ttl_ms=1)
    ticket = held["reservation_id"]
    redis_db.hset(engine.keys[1], ticket, json.dumps({**held, "status": "CONSUMED"}))
    assert engine.expire(ticket)["status"] == "CONSUMED"
    assert engine.release(ticket)["status"] == "CONSUMED"
    assert engine.available() == 8


def test_ticket_types_have_independent_stock_and_global_request_ids(engine):
    second = services.Inventory(2)
    engine.initialize(10)
    second.initialize(3)
    request_id = uuid4()
    held = reserve(engine, request_id=request_id, quantity=2)
    assert reserve(second, request_id=request_id, quantity=2)["status"] == "IDEMPOTENCY_CONFLICT"
    assert engine.reserve(request_id, user_id=2, quantity=2, ttl_ms=60_000)["status"] == "IDEMPOTENCY_CONFLICT"
    assert second.release(held["reservation_id"]) == {"status": "NOT_FOUND"}
    assert second.available() == 3
    assert reserve(second)["status"] == "HELD"
    assert engine.available() == 8
    assert second.available() == 2


def test_initialize_refuses_partial_redis_state(engine, redis_db):
    engine.initialize(10)
    reserve(engine)
    redis_db.delete(engine.keys[0])
    assert engine.initialize(10) == {"status": "RECOVERY_REQUIRED"}
    assert reserve(engine)["status"] == "NOT_INITIALIZED"


@pytest.mark.django_db(transaction=True)
def test_ticket_create_and_enable_initialize_only_after_commit(redis_db):
    event = Event.objects.create(name="Market", slug="market")
    with transaction.atomic():
        ticket = TicketType.objects.create(event=event, name="Standard", price="15.00", capacity=10, is_active=False)
        engine = services.Inventory(ticket.pk)
        assert engine.available() is None
        ticket.capacity = 12
        ticket.save(update_fields=["capacity"])
    assert engine.available() == 12

    # Simulate a previously imported ticket type whose create signal never ran.
    imported, = TicketType.objects.bulk_create([
        TicketType(event=event, name="Imported", price="15.00", capacity=8, is_active=False),
    ])
    imported_engine = services.Inventory(imported.pk)
    with transaction.atomic():
        imported.is_active = True
        imported.save(update_fields=["is_active"])
        assert imported_engine.available() is None
        transaction.set_rollback(True)
    assert imported_engine.available() is None

    imported.save(update_fields=["is_active"])
    assert imported_engine.available() == 8
    reserve(imported_engine)
    imported.is_active = False
    imported.save(update_fields=["is_active"])
    imported.capacity = 40
    imported.is_active = True
    imported.save(update_fields=["capacity", "is_active"])
    assert imported_engine.available() == 7


@pytest.mark.django_db
def test_rebuild_snapshot_reads_durable_inputs_without_reinitializing(redis_db):
    event = Event.objects.create(name="Sale", slug="sale")
    ticket = TicketType.objects.create(event=event, name="Standard", price="15.00", capacity=10)
    buyer = get_user_model().objects.create_user(username="buyer")
    record = Reservation.objects.create(
        user=buyer, ticket_type=ticket, request_id=uuid4(), quantity=2, expires_at=timezone.now(),
    )
    assert prepare_rebuild(ticket.pk) == {
        "ticket_type_id": ticket.pk,
        "capacity": 10,
        "reservations": [{
            "id": record.pk, "user_id": buyer.pk, "request_id": record.request_id,
            "quantity": 2, "status": Reservation.Status.HELD, "expires_at": record.expires_at,
            "created_at": record.created_at,
        }],
    }
    assert initialize_ticket_type(ticket.pk) == {"status": "RECOVERY_REQUIRED"}
    assert services.Inventory(ticket.pk).available() is None
