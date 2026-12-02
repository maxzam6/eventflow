from datetime import timedelta
from uuid import UUID

from django.conf import settings
from django.core.exceptions import ImproperlyConfigured
from django.db import IntegrityError, transaction

from orders.models import OrderReleaseIntent
from orders.release_intents import expire_orders

from waiting_room.services import InvalidCredential, WaitingRoom

from .coordination import inventory_operation, inventory_transaction
from .models import ADMISSION_SESSION_UNIQUE, InventoryRequest, Reservation, TicketType
from .relation_checks import EPOCH
from .services import MAX_QUANTITY, Inventory, InventoryUnavailable

MAX_TICKET_ID = 2**63 - 1


def submit_purchase_request(request_id, *, event_slug, user_id, ticket_type_id, quantity, token, using="default"):
    """Authorize admission before creating a durable, session-scoped inventory request."""
    if (
        type(ticket_type_id) is not int or not 1 <= ticket_type_id <= MAX_TICKET_ID
        or type(quantity) is not int or not 1 <= quantity <= MAX_QUANTITY
    ):
        return {"status": "INVALID_REQUEST"}

    requests = InventoryRequest.objects.using(using)
    fingerprint = {"ticket_type_id": ticket_type_id, "user_id": user_id, "quantity": quantity}
    recorded = requests.select_related("ticket_type__event").filter(pk=request_id).first()
    if recorded is not None:
        if not _same_request(recorded, fingerprint) or recorded.ticket_type.event.slug != event_slug:
            return {"status": "IDEMPOTENCY_CONFLICT"}
        if recorded.admission_session_id is not None:
            return _coordinate_pending_request(recorded, using=using)
        if recorded.status != InventoryRequest.Status.PENDING:
            raise InvalidCredential

    ticket = TicketType.objects.using(using).filter(
        pk=ticket_type_id, is_active=True, event__slug=event_slug,
        event__is_published=True, event__waiting_room_enabled=True,
    ).only("event_id").first()
    if ticket is None:
        return {"status": "TICKET_UNAVAILABLE"}

    claim = WaitingRoom(ticket.event_id, user_id).verify_admission(token)
    ttl_ms = settings.INVENTORY_RESERVATION_TTL_SECONDS * 1000
    if not 1 <= ttl_ms <= MAX_QUANTITY:
        raise ImproperlyConfigured("Invalid INVENTORY_RESERVATION_TTL_SECONDS")

    try:
        with inventory_operation(using=using), transaction.atomic(using=using, durable=True):
            recorded, _ = requests.select_for_update().get_or_create(
                pk=request_id, defaults={
                    **fingerprint, "ttl_ms": ttl_ms, "admission_session_id": claim.session_id,
                    "admission_expires_at": EPOCH + timedelta(milliseconds=claim.expires_at),
                },
            )
            if not _same_request(recorded, fingerprint):
                return {"status": "IDEMPOTENCY_CONFLICT"}
            if recorded.admission_session_id is None:
                if recorded.status != InventoryRequest.Status.PENDING:
                    raise InvalidCredential
                recorded.admission_session_id = claim.session_id
                recorded.admission_expires_at = EPOCH + timedelta(milliseconds=claim.expires_at)
                recorded.save(update_fields=["admission_session_id", "admission_expires_at", "updated_at"], using=using)
    except IntegrityError as error:
        if getattr(getattr(error.__cause__, "diag", None), "constraint_name", None) != ADMISSION_SESSION_UNIQUE:
            raise
        return {"status": "ADMISSION_ALREADY_USED"}
    return _coordinate_pending_request(recorded, using=using)


def _same_request(recorded, fingerprint):
    return all(getattr(recorded, field) == value for field, value in fingerprint.items())


def _coordinate_pending_request(recorded, *, using="default"):
    if recorded.status != InventoryRequest.Status.PENDING:
        return recorded.result
    if recorded.admission_session_id is None:
        raise InvalidCredential

    requests = InventoryRequest.objects.using(using)
    with inventory_operation(using=using):
        recorded = requests.get(pk=recorded.pk)
        if recorded.status != InventoryRequest.Status.PENDING:
            return recorded.result
        result = Inventory(recorded.ticket_type_id).reserve(
            recorded.pk, user_id=recorded.user_id, quantity=recorded.quantity, ttl_ms=recorded.ttl_ms,
        )
        if result["status"] == "IDEMPOTENCY_CONFLICT":
            return result
        if result["status"] not in (InventoryRequest.Status.HELD, InventoryRequest.Status.INSUFFICIENT_STOCK):
            raise InventoryUnavailable("Inventory reservation could not be confirmed")

        with transaction.atomic(using=using, durable=True):
            recorded = requests.select_for_update().get(pk=recorded.pk)
            if recorded.status != InventoryRequest.Status.PENDING:
                return recorded.result
            if result["status"] == InventoryRequest.Status.HELD:
                Reservation.objects.using(using).create(
                    id=UUID(result["reservation_id"]), request=recorded, ticket_type_id=recorded.ticket_type_id,
                    user_id=recorded.user_id, quantity=recorded.quantity,
                    expires_at=EPOCH + timedelta(milliseconds=result["expires_at_ms"]),
                )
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
        if reservation.status == Reservation.Status.EXPIRED:
            expire_orders([reservation.pk], using)
        if reservation.status != Reservation.Status.HELD:
            return reservation.status

        # An interrupted release might already have credited stock even if Redis again shows HELD.
        if OrderReleaseIntent.objects.using(using).filter(
            order__reservation_id=reservation.pk, status=OrderReleaseIntent.Status.DISPATCHING,
        ).exists():
            return "NOT_DUE" if operation == "expire" else "RELEASE_RECOVERY_REQUIRED"

        inventory = Inventory(reservation.ticket_type_id)
        finish = inventory.release if operation == "release" else inventory.expire
        result = finish(reservation.pk)
        status = result["status"]
        # An operation-tagged release must commit with its order and intent.
        if status == Reservation.Status.RELEASED and result.get("operation_id"):
            return status
        if status in (Reservation.Status.RELEASED, Reservation.Status.EXPIRED, Reservation.Status.CONSUMED):
            reservation.status = status
            reservation.save(update_fields=["status"], using=using)
            if status == Reservation.Status.EXPIRED:
                expire_orders([reservation.pk], using)
        return status
