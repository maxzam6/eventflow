from django.db import connections
from django.db.models import Max
from django.db.models.functions import Now

from inventory.coordination import inventory_transaction
from inventory.models import Reservation, ReservationExpiryIntent
from orders.models import OrderReleaseIntent, OrderStatus
from orders.release_intents import _lock_order
from payments.models import PaymentAttempt, PaymentDispatchOutbox, nonfailed_payment_attempts, unresolved_capture


class PaymentAttemptDenied(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def create_payment_attempt_with_outbox(*, order_id, attempt_number, provider, using="default"):
    """Claim the reservation's payment slot and persist its initial publication."""
    with inventory_transaction(using=using):
        reservation, order = _lock_order(order_id, using)
        if order.status != OrderStatus.PENDING_PAYMENT or order.paid_at is not None:
            raise PaymentAttemptDenied("ORDER_NOT_PAYABLE")
        if reservation.status != Reservation.Status.HELD:
            raise PaymentAttemptDenied("RESERVATION_NOT_HELD")

        # Take the time after acquiring both row locks, including any lock wait.
        with connections[using].cursor() as cursor:
            cursor.execute("SELECT clock_timestamp()")
            now, = cursor.fetchone()
        if now >= order.expires_at:
            raise PaymentAttemptDenied("ORDER_PAYMENT_DEADLINE_PASSED")
        if now >= reservation.expires_at:
            raise PaymentAttemptDenied("RESERVATION_DEADLINE_PASSED")
        if OrderReleaseIntent.objects.using(using).filter(order=order).exists():
            raise PaymentAttemptDenied("ORDER_RELEASE_EXISTS")
        if ReservationExpiryIntent.objects.using(using).filter(
            reservation=reservation, status=ReservationExpiryIntent.Status.DISPATCHING,
        ).exists():
            raise PaymentAttemptDenied("RESERVATION_EXPIRY_PENDING")
        if nonfailed_payment_attempts(using).filter(reservation=reservation).exists() or unresolved_capture(reservation.pk, using):
            raise PaymentAttemptDenied("PAYMENT_ATTEMPT_EXISTS")

        attempts = PaymentAttempt.objects.using(using)
        previous = attempts.filter(order=order).aggregate(number=Max("attempt_number"))["number"]
        if attempt_number != (previous or 0) + 1:
            raise PaymentAttemptDenied("PAYMENT_ATTEMPT_NUMBER_OUT_OF_SEQUENCE")
        attempt = attempts.create(
            order=order, reservation=reservation, attempt_number=attempt_number, provider=provider,
            amount=order.amount, currency=order.currency, payment_protocol=order.payment_protocol,
        )
        PaymentDispatchOutbox.objects.using(using).create(payment_attempt=attempt, next_attempt_at=Now())
    return attempt
