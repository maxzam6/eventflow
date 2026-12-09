from uuid import uuid4

from django.db import models
from django.db.models import F, Q
from django.utils import timezone


class OrderStatus(models.TextChoices):
    PENDING_PAYMENT = "PENDING_PAYMENT", "Pending payment"
    RECONCILING = "RECONCILING", "Reconciling"
    PAID = "PAID", "Paid"
    CANCELLED = "CANCELLED", "Cancelled"
    EXPIRED = "EXPIRED", "Expired"
    SUPERSEDED = "SUPERSEDED", "Superseded"


BLOCKING_ORDER = Q(status__in=[OrderStatus.PENDING_PAYMENT, OrderStatus.RECONCILING, OrderStatus.PAID]) | Q(
    paid_at__isnull=False,
)
SINGLE_ACTIVE_ORDER = "order_one_active_reservation"


class Order(models.Model):
    order_id = models.UUIDField(primary_key=True, default=uuid4, editable=False)
    purchase_request = models.OneToOneField("purchases.PurchaseRequest", on_delete=models.PROTECT, related_name="order")
    reservation = models.ForeignKey("inventory.Reservation", on_delete=models.PROTECT, related_name="orders")
    payment_protocol = models.CharField(max_length=2, null=True, editable=False)
    amount = models.DecimalField(max_digits=36, decimal_places=3)
    currency = models.CharField(max_length=3)
    status = models.CharField(max_length=15, choices=OrderStatus, default=OrderStatus.PENDING_PAYMENT)
    created_at = models.DateTimeField(default=timezone.now, editable=False)
    expires_at = models.DateTimeField()
    paid_at = models.DateTimeField(null=True)
    updated_at = models.DateTimeField(auto_now=True)
    # Optional client key scoped to this PurchaseRequest. The purchase UUID is the natural key otherwise.
    idempotency_key = models.UUIDField(null=True, editable=False)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["reservation"], condition=BLOCKING_ORDER, name=SINGLE_ACTIVE_ORDER),
            models.UniqueConstraint(fields=["order_id", "reservation"], name="order_reservation_identity_key"),
            models.CheckConstraint(condition=Q(status__in=OrderStatus.values), name="order_status_valid"),
            models.CheckConstraint(condition=Q(amount__gte=0), name="order_amount_nonnegative"),
            models.CheckConstraint(condition=Q(expires_at__gt=F("created_at")), name="order_payment_window_valid"),
        ]


class OrderReleaseIntent(models.Model):
    class Status(models.TextChoices):
        PREPARED = "PREPARED", "Prepared"
        DISPATCHING = "DISPATCHING", "Dispatching"
        APPLIED = "APPLIED", "Applied"
        REJECTED = "REJECTED", "Rejected"

    class RejectionReason(models.TextChoices):
        DEADLINE_PASSED = "DEADLINE_PASSED", "Reservation deadline passed"

    operation_id = models.UUIDField(primary_key=True, editable=False)
    order = models.OneToOneField(Order, on_delete=models.PROTECT, related_name="release_intent")
    status = models.CharField(max_length=11, choices=Status, default=Status.PREPARED)
    rejection_reason = models.CharField(max_length=15, choices=RejectionReason, null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [
            models.CheckConstraint(
                condition=Q(status__in=["PREPARED", "DISPATCHING", "APPLIED", "REJECTED"]),
                name="order_release_intent_status_valid",
            ),
        ]
