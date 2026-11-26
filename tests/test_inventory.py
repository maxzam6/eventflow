import json
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from io import StringIO
from threading import Barrier
from time import monotonic, sleep
from uuid import UUID, uuid4

import pytest
from django.contrib.auth import get_user_model
from django.core.management import call_command
from django.core.management.base import CommandError
from django.db import DatabaseError, IntegrityError, connections, transaction
from django.test import override_settings
from django.utils import timezone
from kombu.exceptions import OperationalError
from redis import Redis

from events.models import Event
from inventory import recovery, services
from inventory.coordination import InventoryPaused
from inventory.models import InventoryControl, InventoryInitialization, InventoryRequest, Reservation, TicketType
from inventory.recovery import prepare_rebuild
from inventory.reservation_service import expire_reservation, release_reservation, reserve_inventory
from inventory.tasks import (
    MAX_ATTEMPTS,
    initialize_ticket_type,
    process_inventory_initialization,
    scan_inventory_initializations,
)


@pytest.fixture(autouse=True)
def disable_broker_publish(monkeypatch):
    monkeypatch.setattr(process_inventory_initialization, "apply_async", lambda *args, **kwargs: None)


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
        assert InventoryInitialization.objects.get(pk=ticket.pk).status == InventoryInitialization.Status.PENDING
    assert process_inventory_initialization(ticket.pk) == InventoryInitialization.Status.SUCCEEDED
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

    assert not InventoryInitialization.objects.filter(pk=imported.pk).exists()
    imported.save(update_fields=["is_active"])
    assert process_inventory_initialization(imported.pk) == InventoryInitialization.Status.SUCCEEDED
    assert imported_engine.available() == 8
    reserve(imported_engine)
    imported.is_active = False
    imported.save(update_fields=["is_active"])
    imported.capacity = 40
    imported.is_active = True
    imported.save(update_fields=["capacity", "is_active"])
    assert process_inventory_initialization(imported.pk) == InventoryInitialization.Status.SUCCEEDED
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

def open_ticket(name="show", capacity=10):
    event = Event.objects.create(name=name, slug=name)
    ticket = TicketType.objects.create(event=event, name="Standard", price="15.00", capacity=capacity)
    assert process_inventory_initialization(ticket.pk) == InventoryInitialization.Status.SUCCEEDED
    user = get_user_model().objects.create_user(username=name)
    return ticket, user


def journal_reserve(ticket, user, request_id, quantity, *, ttl_ms=60_000):
    return reserve_inventory(request_id, ticket_type_id=ticket.pk, user_id=user.pk, quantity=quantity, ttl_ms=ttl_ms)


@pytest.mark.django_db(transaction=True)
def test_persisted_reservation_retries_after_redis_reply_is_lost(redis_db, monkeypatch):
    ticket, buyer = open_ticket()
    engine = services.Inventory(ticket.pk)
    request_id = uuid4()
    original = services.Inventory.reserve

    def lose_reply(self, *args, **kwargs):
        assert original(self, *args, **kwargs)["status"] == "HELD"
        raise services.InventoryUnavailable("Simulated lost Redis response")

    with monkeypatch.context() as patch:
        patch.setattr(services.Inventory, "reserve", lose_reply)
        with pytest.raises(services.InventoryUnavailable):
            journal_reserve(ticket, buyer, request_id, 2)
    recorded = InventoryRequest.objects.get(pk=request_id)
    assert recorded.status == InventoryRequest.Status.PENDING
    assert recorded.result is None
    assert not Reservation.objects.filter(request_id=request_id).exists()
    assert engine.available() == 8

    result = journal_reserve(ticket, buyer, request_id, 2)
    confirmed = InventoryRequest.objects.get(pk=request_id)
    assert confirmed.status == InventoryRequest.Status.HELD
    assert confirmed.result == result
    assert str(Reservation.objects.get(request_id=request_id).pk) == result["reservation_id"]
    assert journal_reserve(ticket, buyer, request_id, 2) == result
    assert journal_reserve(ticket, buyer, request_id, 1) == {"status": "IDEMPOTENCY_CONFLICT"}
    assert engine.available() == 8



@pytest.mark.django_db(transaction=True)
def test_concurrent_journal_retries_share_one_reservation(redis_db):
    ticket, buyer = open_ticket()
    request_id = uuid4()
    callers = 8
    barrier = Barrier(callers, timeout=5)

    def same_request(_):
        try:
            barrier.wait()
            return journal_reserve(ticket, buyer, request_id, 2)
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=callers) as executor:
        results = list(executor.map(same_request, range(callers)))
    assert all(result == results[0] for result in results)
    assert results[0]["status"] == InventoryRequest.Status.HELD
    assert Reservation.objects.filter(request_id=request_id).count() == 1
    assert services.Inventory(ticket.pk).available() == 8


@pytest.mark.django_db(transaction=True)
def test_reservation_result_is_returned_only_after_durable_commit(redis_db, monkeypatch):
    ticket, buyer = open_ticket()
    request_id = uuid4()
    engine = services.Inventory(ticket.pk)
    original_save = InventoryRequest.save

    def fail_final_save(self, *args, **kwargs):
        if self.status == InventoryRequest.Status.HELD:
            raise DatabaseError("Simulated final PostgreSQL write failure")
        return original_save(self, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(InventoryRequest, "save", fail_final_save)
        with pytest.raises(DatabaseError):
            journal_reserve(ticket, buyer, request_id, 2)
    assert InventoryRequest.objects.get(pk=request_id).status == InventoryRequest.Status.PENDING
    assert not Reservation.objects.filter(request_id=request_id).exists()
    assert engine.available() == 8
    assert journal_reserve(ticket, buyer, request_id, 2)["status"] == "HELD"
    assert engine.available() == 8


@pytest.mark.django_db(transaction=True)
def test_rebuild_inventory_command_restores_redis_and_replays(redis_db, monkeypatch):
    ticket, buyer = open_ticket()
    spare, _ = open_ticket("spare", capacity=4)
    engine = services.Inventory(ticket.pk)
    ids = {kind: uuid4() for kind in ("held", "consumed", "released", "past", "denied", "pending")}
    held = journal_reserve(ticket, buyer, ids["held"], 3)
    consumed = journal_reserve(ticket, buyer, ids["consumed"], 2)
    Reservation.objects.filter(pk=consumed["reservation_id"]).update(status=Reservation.Status.CONSUMED)
    with pytest.raises(IntegrityError):
        with transaction.atomic():
            Reservation.objects.filter(pk=consumed["reservation_id"]).update(status="INVALID")
    released = journal_reserve(ticket, buyer, ids["released"], 1)
    assert release_reservation(released["reservation_id"]) == Reservation.Status.RELEASED
    past = journal_reserve(ticket, buyer, ids["past"], 1, ttl_ms=100)
    denied = journal_reserve(ticket, buyer, ids["denied"], 10)
    assert denied["status"] == InventoryRequest.Status.INSUFFICIENT_STOCK
    assert InventoryRequest.objects.get(pk=ids["denied"]).result == denied

    real_reserve = services.Inventory.reserve

    def lose_reply(self, *args, **kwargs):
        assert real_reserve(self, *args, **kwargs)["status"] == "HELD"
        raise services.InventoryUnavailable("Simulated lost Redis response")

    with monkeypatch.context() as patch:
        patch.setattr(services.Inventory, "reserve", lose_reply)
        with pytest.raises(services.InventoryUnavailable):
            journal_reserve(ticket, buyer, ids["pending"], 1)
    until = monotonic() + 4
    while past["reservation_id"] not in engine.due_reservation_ids() and monotonic() < until:
        sleep(0.025)
    assert past["reservation_id"] in engine.due_reservation_ids()

    # Simulate loss of the inventory namespace while preserving unrelated Redis data.
    unrelated = f"{services.PREFIX}-unrelated"
    redis_db.set(unrelated, "untouched", ex=60)
    try:
        redis_db.unlink(*redis_db.scan_iter(match=f"{services.PREFIX}:*"))
        assert engine.available() is None
        check = StringIO()
        call_command("rebuild_inventory", "--check", stdout=check)
        plan = json.loads(check.getvalue())
        assert plan["mode"] == "check"
        assert plan["pending_requests"] == 1 and plan["expired_holds"] == 1
        assert plan["confirmed_requests"] == 5 and plan["active_holds"] == 1
        assert not InventoryControl.objects.filter(writes_paused=True).exists()
        assert engine.available() is None

        rebuilt = StringIO()
        call_command("rebuild_inventory", "--confirm", stdout=rebuilt)
        assert json.loads(rebuilt.getvalue()) == {**plan, "mode": "rebuilt"}
        assert redis_db.get(unrelated) == "untouched"
        assert engine.available() == 5
        assert services.Inventory(spare.pk).available() == 4
        assert redis_db.zrange(engine.keys[2], 0, -1) == [held["reservation_id"]]
        assert Reservation.objects.get(pk=past["reservation_id"]).status == Reservation.Status.EXPIRED
        assert Reservation.objects.get(pk=consumed["reservation_id"]).status == Reservation.Status.CONSUMED
        for _ in range(2):
            assert engine.release(consumed["reservation_id"])["status"] == Reservation.Status.CONSUMED
            assert engine.expire(consumed["reservation_id"])["status"] == Reservation.Status.CONSUMED
            assert release_reservation(consumed["reservation_id"]) == Reservation.Status.CONSUMED
            assert expire_reservation(consumed["reservation_id"]) == Reservation.Status.CONSUMED
            assert engine.expire(released["reservation_id"])["status"] == Reservation.Status.RELEASED
            assert engine.release(past["reservation_id"])["status"] == Reservation.Status.EXPIRED
        assert engine.reserve(ids["held"], user_id=buyer.pk, quantity=3, ttl_ms=60_000) == held
        assert engine.reserve(ids["denied"], user_id=buyer.pk, quantity=10, ttl_ms=60_000) == denied
        assert journal_reserve(ticket, buyer, ids["held"], 3) == held
        assert journal_reserve(ticket, buyer, ids["denied"], 10) == denied
        assert engine.available() == 5

        pending = InventoryRequest.objects.get(pk=ids["pending"])
        assert pending.status == InventoryRequest.Status.PENDING
        assert redis_db.hget(engine.keys[3], str(pending.pk)) is None
        resumed = journal_reserve(ticket, buyer, pending.pk, 1)
        assert resumed["status"] == Reservation.Status.HELD
        assert journal_reserve(ticket, buyer, pending.pk, 1) == resumed
        assert engine.available() == 4
        assert InventoryControl.objects.get(pk=1).writes_paused is False
    finally:
        redis_db.delete(unrelated)


@pytest.mark.django_db(transaction=True)
def test_recovery_verification_failure_leaves_both_write_gates_closed(redis_db, monkeypatch):
    ticket, buyer = open_ticket()
    engine = services.Inventory(ticket.pk)
    journal_reserve(ticket, buyer, uuid4(), 2)

    def corrupt_rebuild(redis, plan):
        redis.set(engine.keys[0], 999)
        verify(redis, plan)

    verify = recovery._verify_plan
    with monkeypatch.context() as patch:
        patch.setattr(recovery, "_verify_plan", corrupt_rebuild)
        with pytest.raises(CommandError, match="Redis verification failed"):
            call_command("rebuild_inventory", "--confirm")
    assert InventoryControl.objects.get(pk=1).writes_paused
    assert redis_db.exists(engine.keys[4])
    with pytest.raises(InventoryPaused):
        reserve(engine)
    with pytest.raises(InventoryPaused):
        journal_reserve(ticket, buyer, uuid4(), 1)
    # Even losing the Redis maintenance key does not reopen the durable writer.
    redis_db.delete(engine.keys[4])
    with pytest.raises(InventoryPaused):
        journal_reserve(ticket, buyer, uuid4(), 1)
    call_command("rebuild_inventory", "--confirm")
    assert engine.available() == 8
    assert not InventoryControl.objects.get(pk=1).writes_paused


@pytest.mark.django_db(transaction=True)
def test_recovery_refuses_pre_journal_redis_history(redis_db):
    ticket, _ = open_ticket()
    engine = services.Inventory(ticket.pk)
    assert reserve(engine)["status"] == Reservation.Status.HELD
    with pytest.raises(CommandError, match="unjournaled requests"):
        call_command("rebuild_inventory", "--check")
    assert engine.available() == 9
    with pytest.raises(CommandError, match="unjournaled requests"):
        call_command("rebuild_inventory", "--confirm")
    assert InventoryControl.objects.get(pk=1).writes_paused
    assert redis_db.get(engine.keys[0]) == "9"


@pytest.mark.django_db(transaction=True)
def test_initialization_retries_after_real_redis_connection_failure(redis_db):
    ticket = TicketType.objects.create(
        event=Event.objects.create(name="Retry", slug="retry"), name="Standard", price="2.00", capacity=10,
    )
    engine = services.Inventory(ticket.pk)
    with override_settings(INVENTORY_REDIS_URL="redis://127.0.0.1:1/4", INVENTORY_REDIS_TIMEOUT=0.2):
        before = timezone.now()
        assert process_inventory_initialization(ticket.pk) == InventoryInitialization.Status.PENDING
        first = InventoryInitialization.objects.get(pk=ticket.pk)
        assert first.attempt_count == 1 and first.last_error == "REDIS_UNAVAILABLE"
        assert first.next_retry_at >= before + timedelta(seconds=5)
        assert process_inventory_initialization(ticket.pk) is None
        InventoryInitialization.objects.filter(pk=ticket.pk).update(next_retry_at=timezone.now())
        before = timezone.now()
        assert process_inventory_initialization(ticket.pk) == InventoryInitialization.Status.PENDING
        assert InventoryInitialization.objects.get(pk=ticket.pk).next_retry_at >= before + timedelta(seconds=10)

    InventoryInitialization.objects.filter(pk=ticket.pk).update(next_retry_at=timezone.now())
    assert scan_inventory_initializations() == 1
    assert InventoryInitialization.objects.get(pk=ticket.pk).status == InventoryInitialization.Status.SUCCEEDED
    assert engine.available() == 10
    reserve(engine, quantity=2)
    assert process_inventory_initialization(ticket.pk) is None
    assert engine.available() == 8


@pytest.mark.django_db(transaction=True)
def test_initialization_reaches_attempt_limit(redis_db):
    ticket = TicketType.objects.create(
        event=Event.objects.create(name="Limit", slug="limit"), name="Standard", price="2.00", capacity=10,
    )
    with override_settings(INVENTORY_REDIS_URL="redis://127.0.0.1:1/4", INVENTORY_REDIS_TIMEOUT=0.2):
        for _ in range(MAX_ATTEMPTS):
            InventoryInitialization.objects.filter(pk=ticket.pk).update(next_retry_at=timezone.now())
            process_inventory_initialization(ticket.pk)
    task = InventoryInitialization.objects.get(pk=ticket.pk)
    assert task.status == InventoryInitialization.Status.FAILED
    assert task.attempt_count == MAX_ATTEMPTS
    assert scan_inventory_initializations() == 0


@pytest.mark.django_db(transaction=True)
def test_beat_scan_recovers_failed_dispatch_and_escalates_missing_stock(redis_db, monkeypatch):
    def broker_unavailable(*args, **kwargs):
        raise OperationalError("Simulated broker dispatch failure")

    monkeypatch.setattr(process_inventory_initialization, "apply_async", broker_unavailable)
    ticket = TicketType.objects.create(
        event=Event.objects.create(name="Dispatch", slug="dispatch"), name="Standard", price="2.00", capacity=10,
    )
    engine = services.Inventory(ticket.pk)
    assert InventoryInitialization.objects.get(pk=ticket.pk).status == InventoryInitialization.Status.PENDING
    assert engine.available() is None
    assert scan_inventory_initializations() == 1
    assert engine.available() == 10

    user = get_user_model().objects.create_user(username="dispatch")
    journal_reserve(ticket, user, uuid4(), 2)
    redis_db.delete(engine.keys[0])
    ticket.is_active = False
    ticket.save(update_fields=["is_active"])
    ticket.is_active = True
    ticket.save(update_fields=["is_active"])
    assert scan_inventory_initializations() == 1
    assert InventoryInitialization.objects.get(pk=ticket.pk).status == InventoryInitialization.Status.RECOVERY_REQUIRED
    assert engine.available() is None
    assert scan_inventory_initializations() == 0



@pytest.mark.django_db(transaction=True)
def test_recovery_rechecks_expiry_before_opening_writes(redis_db, monkeypatch):
    ticket, buyer = open_ticket()
    engine = services.Inventory(ticket.pk)
    hold = journal_reserve(ticket, buyer, uuid4(), 2, ttl_ms=600)
    verify = recovery._verify_plan

    def wait_for_deadline(redis, plan):
        assert plan.expiry[ticket.pk][hold["reservation_id"]] == hold["expires_at_ms"]
        verify(redis, plan)
        limit = monotonic() + 4
        while monotonic() < limit:
            seconds, microseconds = redis.time()
            if seconds * 1000 + microseconds // 1000 >= hold["expires_at_ms"]:
                return
            sleep(0.02)
        pytest.fail("Redis clock did not reach the reservation deadline")

    with monkeypatch.context() as patch:
        patch.setattr(recovery, "_verify_plan", wait_for_deadline)
        with pytest.raises(CommandError, match="hold expired during verification"):
            call_command("rebuild_inventory", "--confirm")
    assert InventoryControl.objects.get(pk=1).writes_paused
    assert redis_db.exists(engine.keys[4])
    call_command("rebuild_inventory", "--confirm")
    assert engine.available() == 10
    assert Reservation.objects.get(pk=hold["reservation_id"]).status == Reservation.Status.EXPIRED


@pytest.mark.django_db(transaction=True)
def test_beat_entry_reaches_a_real_celery_worker(redis_db, settings):
    from celery.beat import ScheduleEntry, Scheduler
    from celery.contrib.testing.worker import start_worker

    from eventflow.celery import app

    ticket = TicketType.objects.create(
        event=Event.objects.create(name="Beat", slug="beat"), name="Standard", price="2.00", capacity=4,
    )
    engine = services.Inventory(ticket.pk)
    assert engine.available() is None
    queue = f"test-inventory-{uuid4().hex}"
    entry_config = app.conf.beat_schedule["scan-inventory-initializations"]
    entry = ScheduleEntry(name="inventory-test", app=app, options={"queue": queue}, **entry_config)
    scheduler = Scheduler(app=app, lazy=True)
    try:
        with start_worker(
            app, queues=[queue], perform_ping_check=False, shutdown_timeout=10,
        ):
            scheduler.apply_async(entry, advance=False)
            limit = monotonic() + 8
            while monotonic() < limit:
                if InventoryInitialization.objects.get(pk=ticket.pk).status == InventoryInitialization.Status.SUCCEEDED:
                    break
                sleep(0.05)
            else:
                pytest.fail("The scheduled initialization did not reach Celery")
        assert engine.available() == 4
    finally:
        scheduler.close()
        with Redis.from_url(settings.CELERY_BROKER_URL) as broker:
            broker.unlink(queue, f"_kombu.binding.{queue}")
