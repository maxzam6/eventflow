from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from uuid import UUID

from django.conf import settings
from django.core.exceptions import ImproperlyConfigured, ValidationError
from django.db import IntegrityError, OperationalError
from django.utils import timezone

from inventory.coordination import inventory_transaction
from inventory.m2 import consumption_pending, require_mutable_hold
from inventory.models import Reservation
from payments.models import nonfailed_payment_attempts
from purchases.quotes import validate_locked_amount
from purchases.models import PurchaseRequest
from purchases.services import PurchaseError, _verify_live_hold

from .models import BLOCKING_ORDER, SINGLE_ACTIVE_ORDER, Order, OrderReleaseIntent, OrderStatus
from .release_intents import (
    ReleaseExpiryCompleted,
    ReleaseIntentConflict,
    _create_release_intent,
    _lock_order,
    coordinate_release_intent,
    expire_orders,
)

PURCHASE_ORDER_UNIQUE = "orders_order_purchase_request_id_key"


class OrderError(Exception):
    def __init__(self, code, http_status=409):
        super().__init__(code)
        self.code = code
        self.http_status = http_status


class OrderCancellationDenied(OrderError):
    def __init__(self, reason):
        super().__init__("ORDER_NOT_CANCELLABLE")
        self.reason = reason


def create_order(request_id, *, user_id, idempotency_key=None):
    purchases = PurchaseRequest.objects.filter(pk=request_id, user_id=user_id)
    purchase = purchases.first()
    if purchase is None:
        raise OrderError("PURCHASE_REQUEST_NOT_FOUND", 404)

    replay = _find_order(purchase.pk, idempotency_key)
    if replay is not None:
        return replay, False

    try:
        with inventory_transaction(durable=True):
            reservation = Reservation.objects.filter(
                pk=purchase.reservation_id, user_id=user_id,
            ).select_for_update().first()
            if reservation is None:
                raise OrderError("PURCHASE_REQUEST_NOT_FOUND", 404)
            replay = _find_order(purchase.pk, idempotency_key)
            if replay is not None:
                return replay, False
            purchase.refresh_from_db(fields=["status"], from_queryset=purchases.select_for_update())
            if purchase.status != PurchaseRequest.Status.CURRENT:
                raise OrderError("PURCHASE_REQUEST_NOT_CURRENT")

            _check_deadlines(reservation, purchase, timezone.now())
            active = Order.objects.select_for_update().filter(BLOCKING_ORDER, reservation=reservation).first()
            require_mutable_hold(reservation)
            created_at = _verify_live_hold(reservation)
            _check_deadlines(reservation, purchase, created_at)
            expires_at = min(created_at + _payment_ttl(), reservation.expires_at)

            try:
                amount = validate_locked_amount(purchase.final_amount)
            except ValueError:
                raise OrderError("ORDER_AMOUNT_INVALID") from None

            if active is not None:
                _supersede(active)

            order = Order.objects.create(
                purchase_request=purchase, reservation=reservation, amount=amount, payment_protocol=reservation.payment_protocol,
                currency=purchase.target_currency, created_at=created_at, expires_at=expires_at,
                idempotency_key=idempotency_key,
            )
    except IntegrityError as error:
        constraint = getattr(getattr(error.__cause__, "diag", None), "constraint_name", None)
        if constraint == PURCHASE_ORDER_UNIQUE:
            replay = _find_order(purchase.pk, idempotency_key)
            if replay is not None:
                return replay, False
            raise OrderError("ORDER_ALREADY_EXISTS") from None
        if constraint == SINGLE_ACTIVE_ORDER:
            raise OrderError("ORDER_CREATION_CONFLICT") from None
        raise
    except OperationalError as error:
        if getattr(error.__cause__, "sqlstate", None) in {"40001", "40P01", "55P03"}:
            raise OrderError("ORDER_CREATION_CONFLICT") from None
        raise
    except PurchaseError as error:
        raise OrderError(error.code, error.http_status) from None

    return order, True


class OrderCancellationStatus(StrEnum):
    CANCELLED = "CANCELLED"
    EXPIRED = "EXPIRED"
    PENDING = "PENDING"


@dataclass(frozen=True)
class OrderCancellationResult:
    status: OrderCancellationStatus
    order_id: UUID
    operation_id: UUID | None


def cancel_order(order_id, user_id, using="default") -> OrderCancellationResult:
    """Cancel an owned order through its single durable release intent."""
    orders = Order.objects.using(using).filter(
        purchase_request__user_id=user_id, reservation__user_id=user_id,
    )
    reconciled_expiry = False
    try:
        with inventory_transaction(using=using, durable=True):
            try:
                reservation, order = _lock_order(order_id, using, orders=orders)
            except (Order.DoesNotExist, ValidationError):
                raise OrderError("ORDER_NOT_FOUND", 404) from None

            intent = OrderReleaseIntent.objects.using(using).select_for_update().filter(order=order).first()
            if (
                order.status == OrderStatus.PENDING_PAYMENT and order.paid_at is None
                and reservation.status == Reservation.Status.EXPIRED
            ):
                if intent is not None and intent.status in (
                    OrderReleaseIntent.Status.APPLIED, OrderReleaseIntent.Status.DISPATCHING,
                ):
                    raise OrderError("ORDER_CANCELLATION_CONFLICT")
                expire_orders([reservation.pk], using)
                order.refresh_from_db(fields=["status"], using=using)
                if intent is not None:
                    intent.refresh_from_db(fields=["status"], using=using)
                reconciled_expiry = order.status == OrderStatus.RECONCILING

            if not reconciled_expiry:
                if reservation.payment_protocol and consumption_pending(reservation.pk, using):
                    raise OrderCancellationDenied("ORDER_PAYMENT_ATTEMPT_EXISTS")
                result = _cancellation_result(order, reservation, intent)
                if result is not None:
                    return result
                if nonfailed_payment_attempts(using).filter(reservation=reservation).exists():
                    raise OrderCancellationDenied("ORDER_PAYMENT_ATTEMPT_EXISTS")
                if intent is None:
                    intent = _create_release_intent(order, reservation, using)

        if reconciled_expiry:
            raise OrderCancellationDenied("ORDER_RECONCILING")
        outcome = coordinate_release_intent(intent.pk, using=using)
    except ReleaseIntentConflict:
        raise OrderError("ORDER_CANCELLATION_CONFLICT") from None

    # Read all three durable states in one query, including a concurrent worker's commit.
    current = orders.select_related("reservation", "release_intent").filter(pk=order.pk).first()
    confirmed = getattr(current, "release_intent", None)
    if confirmed is None or confirmed.pk != intent.pk:
        raise OrderError("ORDER_CANCELLATION_CONFLICT")
    result = _cancellation_result(current, current.reservation, confirmed)
    if outcome.status == OrderReleaseIntent.Status.APPLIED and (
        result is None or result.status != OrderCancellationStatus.CANCELLED
    ):
        raise OrderError("ORDER_CANCELLATION_CONFLICT")
    if isinstance(outcome, ReleaseExpiryCompleted) and (
        result is None or result.status != OrderCancellationStatus.EXPIRED
    ):
        raise OrderError("ORDER_CANCELLATION_CONFLICT")
    if result is not None:
        return result
    return OrderCancellationResult(OrderCancellationStatus.PENDING, order.pk, intent.pk)


def _cancellation_result(order, reservation, intent):
    """Return a verified terminal result, or leave a held reservation for coordination."""
    if order.paid_at is not None or order.status == OrderStatus.PAID:
        raise OrderCancellationDenied("ORDER_ALREADY_PAID")
    if order.status == OrderStatus.RECONCILING:
        raise OrderCancellationDenied("ORDER_RECONCILING")
    if order.status == OrderStatus.SUPERSEDED:
        raise OrderCancellationDenied("ORDER_SUPERSEDED")
    if order.status not in (OrderStatus.PENDING_PAYMENT, OrderStatus.CANCELLED, OrderStatus.EXPIRED):
        raise OrderError("ORDER_NOT_CANCELLABLE")
    operation_id = intent.pk if intent is not None else None

    if order.status == OrderStatus.CANCELLED:
        if (
            reservation.status != Reservation.Status.RELEASED
            or intent is None
            or intent.status != OrderReleaseIntent.Status.APPLIED
        ):
            raise OrderError("ORDER_CANCELLATION_CONFLICT")
        return OrderCancellationResult(OrderCancellationStatus.CANCELLED, order.pk, operation_id)
    if order.status == OrderStatus.EXPIRED:
        if reservation.status != Reservation.Status.EXPIRED or (
            intent is not None and intent.status != OrderReleaseIntent.Status.REJECTED
        ):
            raise OrderError("ORDER_CANCELLATION_CONFLICT")
        return OrderCancellationResult(OrderCancellationStatus.EXPIRED, order.pk, operation_id)

    if reservation.status != Reservation.Status.HELD:
        raise OrderError("ORDER_CANCELLATION_CONFLICT")
    if intent is None or intent.status in (
        OrderReleaseIntent.Status.PREPARED, OrderReleaseIntent.Status.DISPATCHING,
    ):
        return None
    if intent.status == OrderReleaseIntent.Status.REJECTED:
        if intent.rejection_reason == OrderReleaseIntent.RejectionReason.DEADLINE_PASSED:
            return None
        raise OrderError("ORDER_CANCELLATION_REJECTED")
    raise OrderError("ORDER_CANCELLATION_CONFLICT")


def _find_order(request_id, key):
    order = Order.objects.select_related("purchase_request").filter(purchase_request_id=request_id).first()
    if order is not None and key is not None and order.idempotency_key != key:
        raise OrderError("ORDER_ALREADY_EXISTS")
    return order


def _check_deadlines(reservation, purchase, now):
    if reservation.status == Reservation.Status.EXPIRED:
        raise OrderError("RESERVATION_EXPIRED")
    if reservation.status != Reservation.Status.HELD:
        raise OrderError("RESERVATION_NOT_HELD")
    if now >= reservation.expires_at:
        raise OrderError("RESERVATION_EXPIRED")
    if now >= purchase.quote_expires_at:
        raise OrderError("QUOTE_EXPIRED")


def _payment_ttl():
    seconds = settings.ORDER_PAYMENT_TTL
    if not 0 < seconds <= 2**31 - 1:
        raise ImproperlyConfigured("ORDER_PAYMENT_TTL must be a positive number of seconds")
    return timedelta(seconds=seconds)


def _supersede(order):
    if order.status != OrderStatus.PENDING_PAYMENT or order.paid_at is not None:
        raise OrderError("ACTIVE_ORDER_EXISTS")
    if OrderReleaseIntent.objects.filter(
        order=order, status__in=[OrderReleaseIntent.Status.PREPARED, OrderReleaseIntent.Status.DISPATCHING],
    ).exists():
        raise OrderError("ACTIVE_ORDER_EXISTS")
    if nonfailed_payment_attempts(order._state.db).filter(reservation_id=order.reservation_id).exists():
        raise OrderError("ACTIVE_ORDER_EXISTS")
    order.status = OrderStatus.SUPERSEDED
    order.save(update_fields=["status", "updated_at"])
