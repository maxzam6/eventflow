from django.db import transaction
from django.db.models.functions import Now

from orders.models import Order
from payments.models import PaymentAttempt, PaymentDispatchOutbox


def create_payment_attempt_with_outbox(*, order_id, attempt_number, provider, using="default"):
    """Persist an attempt and its initial publication together."""
    with transaction.atomic(using=using):
        terms = Order.objects.using(using).values("reservation_id", "amount", "currency").get(pk=order_id)
        attempt = PaymentAttempt.objects.using(using).create(
            order_id=order_id, attempt_number=attempt_number, provider=provider, **terms,
        )
        PaymentDispatchOutbox.objects.using(using).create(payment_attempt=attempt, next_attempt_at=Now())
    return attempt
