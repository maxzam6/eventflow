from datetime import timedelta

from django.conf import settings
from django.core.exceptions import ImproperlyConfigured
from django.db import IntegrityError, OperationalError
from django.utils import timezone

from inventory.coordination import inventory_transaction
from inventory.models import Reservation
from purchases.models import PurchaseRequest
from purchases.services import PurchaseError, _verify_live_hold

from .models import BLOCKING_ORDER, SINGLE_ACTIVE_ORDER, Order, OrderReleaseIntent, OrderStatus

PURCHASE_ORDER_UNIQUE = "orders_order_purchase_request_id_key"


class OrderError(Exception):
    def __init__(self, code, http_status=409):
        super().__init__(code)
        self.code = code
        self.http_status = http_status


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
            created_at = _verify_live_hold(reservation)
            _check_deadlines(reservation, purchase, created_at)
            expires_at = min(created_at + _payment_ttl(), reservation.expires_at)

            if active is not None:
                _supersede(active)

            order = Order.objects.create(
                purchase_request=purchase, reservation=reservation, amount=purchase.final_amount,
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
    # Stage 2A can only stop unpaid pending orders. Payment integration must also check attempts here.
    if order.status != OrderStatus.PENDING_PAYMENT or order.paid_at is not None:
        raise OrderError("ACTIVE_ORDER_EXISTS")
    if OrderReleaseIntent.objects.filter(
        order=order, status__in=[OrderReleaseIntent.Status.PREPARED, OrderReleaseIntent.Status.DISPATCHING],
    ).exists():
        raise OrderError("ACTIVE_ORDER_EXISTS")
    order.status = OrderStatus.SUPERSEDED
    order.save(update_fields=["status", "updated_at"])
