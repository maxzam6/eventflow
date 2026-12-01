from uuid import UUID

from inventory.coordination import inventory_transaction
from inventory.models import Reservation
from inventory.relation_checks import epoch_ms, request_relation_error
from inventory.services import Inventory

from .models import Order, OrderReleaseIntent, OrderStatus


class ReleaseIntentConflict(Exception):
    pass


def record_release_intent(order_id, operation_id, *, using="default"):
    """Persist the operation before issuing any Redis write."""
    operation_id = UUID(str(operation_id))
    with inventory_transaction(using=using, durable=True):
        reservation, order = _lock_order(order_id, using)
        intents = OrderReleaseIntent.objects.using(using)
        existing = intents.filter(order=order).first()
        if existing is not None:
            if existing.pk != operation_id:
                raise ReleaseIntentConflict("An intent already belongs to this order")
            return existing
        _require_pending_order(order)
        if reservation.status != Reservation.Status.HELD or request_relation_error(reservation.request, reservation):
            raise ReleaseIntentConflict("Reservation cannot start a release")
        return intents.create(operation_id=operation_id, order=order)


def coordinate_release_intent(operation_id, *, using="default"):
    """Replay an existing intent using its original operation ID."""
    intents = OrderReleaseIntent.objects.using(using)
    recorded = intents.get(pk=operation_id)
    if recorded.status != OrderReleaseIntent.Status.PENDING:
        return recorded
    with inventory_transaction(using=using, durable=True):
        reservation, order = _lock_order(recorded.order_id, using)
        intent = intents.select_for_update().get(pk=recorded.pk)
        if intent.status != OrderReleaseIntent.Status.PENDING:
            return intent
        _require_pending_order(order)
        if request_relation_error(reservation.request, reservation):
            raise ReleaseIntentConflict("Reservation ledger disagrees with the original request")
        if reservation.status in (Reservation.Status.EXPIRED, Reservation.Status.CONSUMED):
            return _reject(intent, using)

        engine = Inventory(reservation.ticket_type_id)
        if reservation.status == Reservation.Status.RELEASED:
            receipt = engine.inspect_hold(reservation.pk)
            if receipt["status"] == Reservation.Status.RELEASED and receipt.get("operation_id") != str(intent.pk):
                return _reject(intent, using)
        else:
            receipt = engine.release(
                reservation.pk, operation_id=intent.pk, quantity=reservation.quantity,
                expires_at_ms=epoch_ms(reservation.expires_at),
            )
            if receipt["status"] == "RELEASE_CONFLICT":
                return _reject(intent, using)
        status = receipt["status"]
        if (
            receipt.get("reservation_id") != str(reservation.pk) or receipt.get("quantity") != reservation.quantity
            or receipt.get("expires_at_ms") != epoch_ms(reservation.expires_at)
            or reservation.status not in (Reservation.Status.HELD, status)
        ):
            raise ReleaseIntentConflict("Redis release receipt disagrees with the reservation")
        if status == Reservation.Status.RELEASED and receipt.get("operation_id") == str(intent.pk):
            persist_release(intent, order, reservation, using)
        elif status in (Reservation.Status.EXPIRED, Reservation.Status.CONSUMED):
            reservation.status = status
            reservation.save(update_fields=["status"], using=using)
            return _reject(intent, using)
        else:
            raise ReleaseIntentConflict("Redis did not confirm a terminal result")
        return intent


def persist_release(intent, order, reservation, using):
    """Commit verified receipt changes together under the caller's inventory lock."""
    reservation.status = Reservation.Status.RELEASED
    reservation.save(update_fields=["status"], using=using)
    order.status = OrderStatus.CANCELLED
    order.save(update_fields=["status", "updated_at"], using=using)
    intent.status = OrderReleaseIntent.Status.APPLIED
    intent.save(update_fields=["status", "updated_at"], using=using)


def _lock_order(order_id, using):
    orders = Order.objects.using(using)
    reservation = Reservation.objects.using(using).select_for_update().get(
        pk=orders.values_list("reservation_id", flat=True).get(pk=order_id),
    )
    return reservation, orders.select_for_update().get(pk=order_id)


def _require_pending_order(order):
    if order.status != OrderStatus.PENDING_PAYMENT or order.paid_at is not None:
        raise ReleaseIntentConflict("Order cannot release its reservation")


def _reject(intent, using):
    intent.status = OrderReleaseIntent.Status.REJECTED
    intent.save(update_fields=["status", "updated_at"], using=using)
    return intent
