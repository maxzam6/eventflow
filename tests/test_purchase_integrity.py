from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
from queue import Queue
from threading import Barrier, Event
from time import monotonic, sleep
from uuid import uuid4

import pytest
from django.contrib.auth import get_user_model
from django.db import IntegrityError, connection, connections, transaction
from django.db.migrations.executor import MigrationExecutor
from django.utils import timezone

from events.models import Event as SaleEvent
from inventory.models import Reservation, TicketType
from purchases.models import PurchaseRequest
from purchases.services import create_initial_purchase, revise_purchase
from test_inventory import disable_broker_publish, journal_reserve, open_ticket, redis_db


pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def reservation(redis_db):
    ticket, buyer = open_ticket()
    hold = journal_reserve(ticket, buyer, uuid4(), 2)
    return Reservation.objects.select_related("ticket_type").get(pk=hold["reservation_id"])


def insert_purchase(reservation, **overrides):
    """Issue a direct ORM INSERT so application validations cannot mask database errors."""
    now = timezone.now()
    fields = {
        "reservation_id": reservation.pk,
        "user_id": reservation.user_id,
        "ticket_type_id": reservation.ticket_type_id,
        "event_id": reservation.ticket_type.event_id,
        "product_name": "Standard",
        "quantity": reservation.quantity,
        "original_unit_price": Decimal("15.00"),
        "original_currency": "USD",
        "target_currency": "USD",
        "exchange_rate": Decimal(1),
        "rate_source": "SAME_CURRENCY",
        "rate_at": now,
        "quoted_at": now,
        "quote_expires_at": now + timedelta(seconds=30),
        "rounding_mode": "ROUND_HALF_UP",
        "currency_places": 2,
        "final_amount": Decimal(30),
        "revision_number": 1,
        "idempotency_key": uuid4(),
    }
    return PurchaseRequest.objects.create(**(fields | overrides))


def rejected_constraint(error):
    return error.value.__cause__.diag.constraint_name


def test_empty_chain_and_first_version_are_valid(reservation):
    assert not reservation.purchase_requests.exists()
    version = insert_purchase(reservation)
    assert reservation.purchase_requests.get(status="CURRENT") == version


@pytest.mark.parametrize("field", ["user_id", "ticket_type_id", "quantity", "event_id"])
def test_direct_insert_rejects_mismatched_reservation_identity(reservation, field):
    other_ticket, other_user = open_ticket("alternate")
    value = {
        "user_id": other_user.pk,
        "ticket_type_id": other_ticket.pk,
        "quantity": reservation.quantity + 1,
        "event_id": other_ticket.event_id,
    }[field]
    if field == "ticket_type_id":
        # Match the forged ticket's event so the reservation key is the only violation.
        fields = {"ticket_type_id": value, "event_id": other_ticket.event_id}
    else:
        fields = {field: value}
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        insert_purchase(reservation, **fields)
    assert rejected_constraint(error) == (
        "purchase_ticket_event_fk" if field == "event_id" else "purchase_reservation_identity_fk"
    )
    assert not reservation.purchase_requests.exists()


@pytest.mark.parametrize("field", ["user_id", "ticket_type_id", "quantity"])
def test_parent_update_cannot_break_purchase_identity(reservation, field):
    insert_purchase(reservation)
    other_ticket, other_user = open_ticket("alternate")
    value = {
        "user_id": other_user.pk,
        "ticket_type_id": other_ticket.pk,
        "quantity": reservation.quantity + 1,
    }[field]
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        Reservation.objects.filter(pk=reservation.pk).update(**{field: value})
    assert rejected_constraint(error) == "purchase_reservation_identity_fk"


def test_referenced_ticket_cannot_move_events_and_price_can_change(reservation):
    version = insert_purchase(reservation)
    other_event = SaleEvent.objects.create(name="Alternate", slug="alternate")
    tickets = TicketType.objects.filter(pk=reservation.ticket_type_id)
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        tickets.update(event=other_event)
    assert rejected_constraint(error) == "purchase_ticket_event_fk"
    assert tickets.update(price=Decimal("125.50")) == 1
    version.refresh_from_db()
    assert version.event_id == reservation.ticket_type.event_id
    assert version.original_unit_price == Decimal("15.00")


def test_retiring_last_current_without_replacement_fails_at_commit(reservation):
    version = insert_purchase(reservation)
    chain = reservation.purchase_requests
    with pytest.raises(IntegrityError, match=str(reservation.pk)) as error, transaction.atomic():
        chain.filter(pk=version.pk).update(status="SUPERSEDED")
        assert not chain.filter(status="CURRENT").exists()
    assert rejected_constraint(error) == "purchase_current_required"
    assert chain.get(status="CURRENT") == version


def test_version_switch_accepts_transactional_replacement_and_protects_history(reservation):
    first = insert_purchase(reservation)
    chain = reservation.purchase_requests
    with transaction.atomic():
        chain.filter(pk=first.pk).update(status="SUPERSEDED")
        second = insert_purchase(
            reservation, revision_number=2, previous_request=first, source_request=first,
            target_currency="EUR", rate_source="OPEN_EXCHANGE_RATES",
            exchange_rate=Decimal("0.75"), final_amount=Decimal("22.50"),
        )
    assert chain.get(status="CURRENT") == second
    with pytest.raises(IntegrityError, match="immutable"), transaction.atomic():
        chain.filter(pk=first.pk).update(status="CURRENT")
    with pytest.raises(IntegrityError, match="cannot be deleted"), transaction.atomic():
        chain.filter(pk=second.pk).delete()
    assert chain.get(status="CURRENT") == second


def test_failed_replacement_rolls_back_retirement(reservation):
    first = insert_purchase(reservation)
    chain = reservation.purchase_requests
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        chain.update(status="SUPERSEDED")
        insert_purchase(
            reservation, revision_number=2, previous_request=first, source_request=first,
            quantity=reservation.quantity + 1,
        )
    assert rejected_constraint(error) == "purchase_reservation_identity_fk"
    assert chain.get() == first
    assert chain.get().status == "CURRENT"


def test_reservation_expiry_keeps_its_current_snapshot(reservation):
    first = insert_purchase(reservation)
    snapshot = PurchaseRequest.objects.values().get(pk=first.pk)
    Reservation.objects.filter(pk=reservation.pk).update(status="EXPIRED")
    assert PurchaseRequest.objects.values().get(pk=first.pk) == snapshot


def test_concurrent_revisions_commit_only_one_current(reservation, settings):
    settings.TICKET_PRICE_CURRENCY = "USD"
    first, _ = create_initial_purchase(
        reservation.pk, user_id=reservation.user_id, idempotency_key=uuid4(), target_currency="USD",
    )
    ready = Barrier(2)

    def revise(_):
        db = connections["default"]
        try:
            db.ensure_connection()
            pid = db.connection.info.backend_pid
            ready.wait(timeout=10)
            version, _ = revise_purchase(first.pk, user_id=reservation.user_id, idempotency_key=uuid4())
            return pid, version.revision_number
        finally:
            db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(revise, range(2)))
    assert len({pid for pid, _ in results}) == 2
    assert sorted(revision for _, revision in results) == [2, 3]
    assert reservation.purchase_requests.count() == 3
    assert reservation.purchase_requests.get(status="CURRENT").revision_number == 3


def test_concurrent_direct_insert_and_parent_write_cannot_both_commit(reservation):
    version_inserted = Event()
    updater_pids = Queue()

    def insert():
        db = connections["default"]
        try:
            with transaction.atomic():
                version = insert_purchase(reservation)
                version_inserted.set()
                updater_pid = updater_pids.get(timeout=10)
                deadline = monotonic() + 5
                with db.cursor() as cursor:
                    while monotonic() < deadline:
                        cursor.execute("SELECT %s = ANY(pg_blocking_pids(%s))", [
                            db.connection.info.backend_pid, updater_pid,
                        ])
                        if cursor.fetchone()[0]:
                            break
                        sleep(0.01)
                    else:
                        pytest.fail("The parent update did not contend with the purchase insert")
            return version.pk
        finally:
            db.close()

    def move_quantity():
        db = connections["default"]
        try:
            assert version_inserted.wait(timeout=10)
            with pytest.raises(IntegrityError) as error, transaction.atomic():
                db.ensure_connection()
                updater_pids.put(db.connection.info.backend_pid)
                Reservation.objects.filter(pk=reservation.pk).update(quantity=reservation.quantity + 1)
            return rejected_constraint(error)
        finally:
            db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        insertion = pool.submit(insert)
        update = pool.submit(move_quantity)
        assert update.result(timeout=15) == "purchase_reservation_identity_fk"
        assert reservation.purchase_requests.get(status="CURRENT").pk == insertion.result(timeout=15)
    assert Reservation.objects.get(pk=reservation.pk).quantity == reservation.quantity


def test_migration_reports_existing_ids_and_can_be_reversed_without_losing_data(reservation):
    before = [("purchases", "0001_initial")]
    after = [("purchases", "0002_purchase_integrity")]
    version = insert_purchase(reservation)
    snapshot = PurchaseRequest.objects.values().get(pk=version.pk)

    try:
        MigrationExecutor(connection).migrate(before)
        assert PurchaseRequest.objects.values().get(pk=version.pk) == snapshot
        with transaction.atomic():
            Reservation.objects.filter(pk=reservation.pk).update(quantity=reservation.quantity + 1)
            PurchaseRequest.objects.filter(pk=version.pk).update(status="SUPERSEDED")
            with pytest.raises(IntegrityError, match="Purchase integrity preflight failed") as error:
                MigrationExecutor(connection).migrate(after)
            detail = error.value.__cause__.diag.message_detail
            assert f"Mismatched PurchaseRequest IDs: {version.pk}" in detail
            assert f"Reservation IDs without exactly one CURRENT: {reservation.pk}" in detail
            assert PurchaseRequest.objects.filter(pk=version.pk, status="SUPERSEDED").exists()
            transaction.set_rollback(True)
    finally:
        executor = MigrationExecutor(connection)
        executor.migrate(executor.loader.graph.leaf_nodes())
    assert PurchaseRequest.objects.values().get(pk=version.pk) == snapshot
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        PurchaseRequest.objects.filter(pk=version.pk).update(status="SUPERSEDED")
    assert rejected_constraint(error) == "purchase_current_required"
