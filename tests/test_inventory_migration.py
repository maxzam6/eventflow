from datetime import timedelta
from uuid import uuid4

import pytest
from django.db import connection
from django.db.migrations.executor import MigrationExecutor

from inventory.relation_checks import EPOCH

BEFORE = [("inventory", "0002_inventory_recovery")]
AFTER = [("inventory", "0003_reservation_request_relation")]


def request_column_identity():
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT attrelid, attnum FROM pg_attribute "
            "WHERE attrelid = 'inventory_reservation'::regclass AND attname = 'request_id' AND NOT attisdropped"
        )
        return cursor.fetchone()


@pytest.mark.django_db(transaction=True)
def test_migration_rejects_orphans_and_inconsistency_then_preserves_valid_rows():
    executor = MigrationExecutor(connection)
    executor.migrate(BEFORE)
    historical = executor.loader.project_state(BEFORE).apps
    user_model = historical.get_model("auth", "User")
    event_model = historical.get_model("events", "Event")
    ticket_model = historical.get_model("inventory", "TicketType")
    reservation_model = historical.get_model("inventory", "Reservation")
    request_model = historical.get_model("inventory", "InventoryRequest")
    request_id, reservation_id = uuid4(), uuid4()

    try:
        user = user_model.objects.create(username="relation-migration")
        event = event_model.objects.create(name="Migration", slug="relation-migration")
        ticket = ticket_model.objects.create(event_id=event.pk, name="General", price=5, capacity=10)
        expiry = 1_900_000_000_000
        reservation_model.objects.create(
            id=reservation_id, request_id=request_id, user_id=user.pk, ticket_type_id=ticket.pk,
            quantity=2, status="RELEASED", expires_at=EPOCH + timedelta(milliseconds=expiry),
        )
        column_before = request_column_identity()
        assert column_before is not None
        with pytest.raises(RuntimeError, match=f"Orphan Reservation IDs: {reservation_id}"):
            MigrationExecutor(connection).migrate(AFTER)
        assert reservation_model.objects.get(pk=reservation_id).request_id == request_id
        assert not request_model.objects.filter(pk=request_id).exists()

        result = {
            "status": "HELD", "reservation_id": str(reservation_id),
            "quantity": 1, "expires_at_ms": expiry, "available": 9,
        }
        request_model.objects.create(
            request_id=request_id, user_id=user.pk, ticket_type_id=ticket.pk, quantity=1,
            ttl_ms=1000, status="HELD", result=result,
        )
        with pytest.raises(RuntimeError, match=f"request {request_id}.*quantity disagrees"):
            MigrationExecutor(connection).migrate(AFTER)
        assert request_column_identity() == column_before
        assert reservation_model.objects.get(pk=reservation_id).quantity == 2

        result.update(quantity=2, available=8)
        request_model.objects.filter(pk=request_id).update(quantity=2, result=result)
        migrated = MigrationExecutor(connection).migrate(AFTER).apps
        saved = migrated.get_model("inventory", "Reservation").objects.get(pk=reservation_id)
        assert saved.request_id == request_id
        assert saved.status == "RELEASED"
        assert saved.request.result == result
        assert request_column_identity() == column_before
        with connection.cursor() as cursor:
            constraints = connection.introspection.get_constraints(cursor, "inventory_reservation")
        for_request = [value for value in constraints.values() if value["columns"] == ["request_id"]]
        assert sum(value["unique"] for value in for_request) == 1
        assert any(value["foreign_key"] == ("inventory_inventoryrequest", "request_id") for value in for_request)

        executor = MigrationExecutor(connection)
        latest = executor.migrate(executor.loader.graph.leaf_nodes("inventory")).apps
        legacy = latest.get_model("inventory", "InventoryRequest").objects.get(pk=request_id)
        assert legacy.admission_session_id is None
        assert legacy.admission_expires_at is None
        assert legacy.reservation.pk == reservation_id
    finally:
        # Restore the test schema even if a preflight assertion fails.
        reservation_model.objects.filter(pk=reservation_id).delete()
        request_model.objects.filter(pk=request_id).delete()
        executor = MigrationExecutor(connection)
        executor.migrate(executor.loader.graph.leaf_nodes("inventory"))
