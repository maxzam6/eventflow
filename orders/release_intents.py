from dataclasses import dataclass
from uuid import UUID, uuid4

from django.db import transaction
from django.db.models import Case, Exists, OuterRef, Value, When
from django.utils import timezone

from inventory.coordination import inventory_operation, inventory_transaction
from inventory.m2 import consumption_pending, require_mutable_hold
from inventory.models import Reservation, ReservationExpiryIntent
from inventory.relation_checks import epoch_ms, request_relation_error, valid_release_decision
from inventory.services import Inventory
from payments.models import nonfailed_payment_attempts

from .models import Order, OrderReleaseIntent, OrderStatus


class ReleaseIntentConflict(Exception):
    pass


class ReleaseExpiryIncomplete(Exception):
    def __init__(self, status, *, operation_id=None):
        super().__init__(f"Expiry handoff did not confirm an expired reservation: {status}")
        self.status = status
        self.operation_id = operation_id


@dataclass(frozen=True)
class ReleaseExpiryCompleted:
    intent: OrderReleaseIntent
    status = Reservation.Status.EXPIRED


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
        return _create_release_intent(order, reservation, using, operation_id=operation_id)


def _create_release_intent(order, reservation, using, *, operation_id=None):
    """Create an intent while the caller holds the reservation and order locks."""
    _require_pending_order(order)
    if reservation.status != Reservation.Status.HELD or request_relation_error(reservation.request, reservation):
        raise ReleaseIntentConflict("Reservation cannot start a release")
    _require_no_payment_attempt(reservation, using)
    return OrderReleaseIntent.objects.using(using).create(
        operation_id=uuid4() if operation_id is None else operation_id, order=order,
    )


def coordinate_release_intent(operation_id, *, using="default"):
    """Dispatch once and advance deadline rejections through the existing expiry service."""
    intent = OrderReleaseIntent.objects.using(using).get(pk=operation_id)
    if intent.status == OrderReleaseIntent.Status.PREPARED:
        intent = _dispatch_prepared_release(intent, using)
    if (
        intent.status == OrderReleaseIntent.Status.REJECTED
        and intent.rejection_reason == OrderReleaseIntent.RejectionReason.DEADLINE_PASSED
    ):
        return _complete_expiry_handoff(intent, using)
    return intent


def _dispatch_prepared_release(recorded, using):
    intents = OrderReleaseIntent.objects.using(using)
    # A session lock spans both commits so recovery cannot mistake a live dispatch for an interrupted one.
    with inventory_operation(using=using):
        with transaction.atomic(using=using, durable=True):
            reservation, order = _lock_order(recorded.order_id, using)
            intent = intents.select_for_update().get(pk=recorded.pk)
            if intent.status != OrderReleaseIntent.Status.PREPARED:
                return intent
            if ReservationExpiryIntent.objects.using(using).filter(
                reservation=reservation, status=ReservationExpiryIntent.Status.DISPATCHING,
            ).exists():
                return intent
            _require_pending_order(order)
            if request_relation_error(reservation.request, reservation):
                raise ReleaseIntentConflict("Reservation ledger disagrees with the original request")
            if reservation.status == Reservation.Status.EXPIRED:
                expire_orders([reservation.pk], using)
                intent.refresh_from_db()
                return intent
            if reservation.status != Reservation.Status.HELD:
                return _reject(intent, using)
            _require_no_payment_attempt(reservation, using)
            require_mutable_hold(reservation, using)
            intent.status = OrderReleaseIntent.Status.DISPATCHING
            intent.save(update_fields=["status", "updated_at"], using=using)

        with transaction.atomic(using=using, durable=True):
            reservation, order = _lock_order(recorded.order_id, using)
            intent = intents.select_for_update().get(pk=recorded.pk)
            return _dispatch_release(intent, order, reservation, using)


def _complete_expiry_handoff(intent, using):
    # Enter the expiry service only after the release transaction and session lock end.
    from inventory.reservation_service import expire_reservation

    order = Order.objects.using(using).select_related("reservation").get(pk=intent.order_id)
    status = order.reservation.status
    if status == Reservation.Status.HELD:
        status = expire_reservation(order.reservation_id, using=using)
        if status == Reservation.Status.EXPIRED:
            order.refresh_from_db(fields=["status"])
    if status != Reservation.Status.EXPIRED:
        raise ReleaseExpiryIncomplete(status, operation_id=intent.pk)
    if order.status != OrderStatus.EXPIRED:
        raise ReleaseExpiryIncomplete(order.status, operation_id=intent.pk)
    return ReleaseExpiryCompleted(intent)


def _dispatch_release(intent, order, reservation, using):
    _require_pending_order(order)
    if intent.status != OrderReleaseIntent.Status.DISPATCHING or reservation.status != Reservation.Status.HELD:
        raise ReleaseIntentConflict("Dispatch no longer owns a held reservation")
    _require_no_payment_attempt(reservation, using)
    require_mutable_hold(reservation, using)
    engine = Inventory(reservation.ticket_type_id)
    deadline = epoch_ms(reservation.expires_at)
    receipt = engine.release(
        reservation.pk, operation_id=intent.pk, quantity=reservation.quantity, expires_at_ms=deadline,
    )
    status = receipt["status"]
    if status == "RELEASE_CONFLICT":
        return _reject(intent, using)
    identity = {
        "reservation_id": str(reservation.pk), "quantity": reservation.quantity, "expires_at_ms": deadline,
    }
    if any(type(receipt.get(key)) is not type(value) or receipt[key] != value for key, value in identity.items()):
        raise ReleaseIntentConflict("Redis release receipt disagrees with the reservation")
    if status == "DEADLINE_PASSED":
        now_ms = receipt.get("now_ms")
        score = receipt.get("expiry_score")
        if type(now_ms) is not int or now_ms < deadline or type(score) is not int or score != deadline:
            raise ReleaseIntentConflict("Redis did not confirm the reservation deadline passed")
        if "operation_id" in receipt:
            raise ReleaseIntentConflict("Redis deadline reply unexpectedly contains an operation ID")
        return _reject(intent, using, reason=OrderReleaseIntent.RejectionReason.DEADLINE_PASSED)
    if status == Reservation.Status.RELEASED and receipt.get("operation_id") == str(intent.pk):
        if not valid_release_decision(receipt, deadline):
            raise ReleaseIntentConflict("Redis release receipt lacks valid deadline evidence")
        persist_release(intent, order, reservation, using)
    elif status == Reservation.Status.EXPIRED and not receipt.get("operation_id"):
        reservation.status = status
        reservation.save(update_fields=["status"], using=using)
        expire_orders([reservation.pk], using)
        intent.refresh_from_db()
    elif status == Reservation.Status.CONSUMED:
        if reservation.payment_protocol:
            raise ReleaseIntentConflict("Only M2 confirmation can consume this reservation")
        reservation.status = status
        reservation.save(update_fields=["status"], using=using)
        _reject(intent, using)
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


def expire_orders(reservation_ids, using):
    """Synchronize dependent order state in the transaction recording inventory expiry."""
    if not reservation_ids:
        return
    blocking_payment = nonfailed_payment_attempts(using).filter(reservation_id=OuterRef("reservation_id"))
    Order.objects.using(using).filter(
        reservation_id__in=reservation_ids, status=OrderStatus.PENDING_PAYMENT,
    ).update(
        status=Case(
            When(Exists(blocking_payment), then=Value(OrderStatus.RECONCILING)),
            default=Value(OrderStatus.EXPIRED),
        ),
        updated_at=timezone.now(),
    )
    OrderReleaseIntent.objects.using(using).filter(
        order__reservation_id__in=reservation_ids,
        status__in=[OrderReleaseIntent.Status.PREPARED, OrderReleaseIntent.Status.DISPATCHING],
    ).update(status=OrderReleaseIntent.Status.REJECTED, updated_at=timezone.now())


def _lock_order(order_id, using, *, orders=None):
    if orders is None:
        orders = Order.objects.using(using)
    reservation = Reservation.objects.using(using).select_for_update().get(
        pk=orders.values_list("reservation_id", flat=True).get(pk=order_id),
    )
    return reservation, orders.select_for_update(of=("self",)).get(pk=order_id)


def _require_pending_order(order):
    if order.status != OrderStatus.PENDING_PAYMENT or order.paid_at is not None:
        raise ReleaseIntentConflict("Order cannot release its reservation")


def _require_no_payment_attempt(reservation, using):
    if reservation.payment_protocol and consumption_pending(reservation.pk, using):
        raise ReleaseIntentConflict("M2 consumption owns this reservation")
    if nonfailed_payment_attempts(using).filter(reservation=reservation).exists():
        raise ReleaseIntentConflict("Reservation has a non-failed payment attempt")


def _reject(intent, using, *, reason=None):
    intent.status = OrderReleaseIntent.Status.REJECTED
    intent.rejection_reason = reason
    intent.save(update_fields=["status", "rejection_reason", "updated_at"], using=using)
    return intent
