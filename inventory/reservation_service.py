from datetime import UTC, datetime, timedelta
from uuid import UUID

from .coordination import inventory_transaction
from .models import InventoryRequest, Reservation
from .services import MAX_QUANTITY, Inventory

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def reserve_inventory(request_id, *, ticket_type_id, user_id, quantity, ttl_ms, using="default"):
    """Journal the request before Redis and commit the outcome before returning it."""
    request_id = UUID(str(request_id))
    inventory = Inventory(ticket_type_id)
    if type(user_id) is not int or user_id < 1:
        raise ValueError("user_id must be a positive integer")
    if type(quantity) is not int or not 1 <= quantity <= MAX_QUANTITY:
        return {"status": "INVALID_QUANTITY"}
    if type(ttl_ms) is not int or not 1 <= ttl_ms <= MAX_QUANTITY:
        raise ValueError("ttl_ms must be between 1 and 2147483647")

    requests = InventoryRequest.objects.using(using)
    fingerprint = {"ticket_type_id": ticket_type_id, "user_id": user_id, "quantity": quantity, "ttl_ms": ttl_ms}
    with inventory_transaction(using=using, durable=True):
        recorded, _ = requests.get_or_create(request_id=request_id, defaults=fingerprint)
        if any(getattr(recorded, field) != value for field, value in fingerprint.items()):
            return {"status": "IDEMPOTENCY_CONFLICT"}
        if recorded.status != InventoryRequest.Status.PENDING:
            return recorded.result

    with inventory_transaction(using=using, durable=True):
        recorded = requests.select_for_update().get(pk=request_id)
        if recorded.status != InventoryRequest.Status.PENDING:
            return recorded.result
        result = inventory.reserve(request_id, user_id=user_id, quantity=quantity, ttl_ms=ttl_ms)
        if result["status"] == InventoryRequest.Status.HELD:
            Reservation.objects.using(using).create(
                id=UUID(result["reservation_id"]), request_id=request_id, ticket_type_id=ticket_type_id,
                user_id=user_id, quantity=quantity, expires_at=EPOCH + timedelta(milliseconds=result["expires_at_ms"]),
            )
        elif result["status"] != InventoryRequest.Status.INSUFFICIENT_STOCK:
            return result

        recorded.status = result["status"]
        recorded.result = result
        recorded.save(update_fields=["status", "result", "updated_at"], using=using)
    return result


def release_reservation(reservation_id, *, using="default"):
    return _finish_reservation(reservation_id, "release", using=using)


def expire_reservation(reservation_id, *, using="default"):
    return _finish_reservation(reservation_id, "expire", using=using)


def _finish_reservation(reservation_id, operation, *, using):
    with inventory_transaction(using=using, durable=True):
        reservation = Reservation.objects.using(using).select_for_update().get(pk=reservation_id)
        if reservation.status != Reservation.Status.HELD:
            return reservation.status

        inventory = Inventory(reservation.ticket_type_id)
        finish = inventory.release if operation == "release" else inventory.expire
        status = finish(reservation.pk)["status"]
        if status in (Reservation.Status.RELEASED, Reservation.Status.EXPIRED, Reservation.Status.CONSUMED):
            reservation.status = status
            reservation.save(update_fields=["status"], using=using)
        return status
