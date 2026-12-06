from uuid import uuid4

from django.db import models
from django.db.models import Q


class PaymentAttemptStatus(models.TextChoices):
    DISPATCHING = "DISPATCHING", "Dispatching"
    PENDING = "PENDING", "Pending"
    UNKNOWN = "UNKNOWN", "Unknown"
    SUCCEEDED = "SUCCEEDED", "Succeeded"
    FAILED = "FAILED", "Failed"


UNRESOLVED_STATUSES = (
    PaymentAttemptStatus.DISPATCHING,
    PaymentAttemptStatus.PENDING,
    PaymentAttemptStatus.UNKNOWN,
)
RECONCILABLE_STATUSES = (PaymentAttemptStatus.PENDING, PaymentAttemptStatus.UNKNOWN)


class PaymentAttempt(models.Model):
    # The same UUID is used as the idempotency key at the provider.
    id = models.UUIDField(primary_key=True, default=uuid4, editable=False)
    order = models.ForeignKey("orders.Order", on_delete=models.PROTECT, related_name="payment_attempts", db_index=False)
    reservation = models.ForeignKey("inventory.Reservation", on_delete=models.PROTECT, related_name="payment_attempts")
    attempt_number = models.PositiveIntegerField()
    provider = models.CharField(max_length=32)
    provider_payment_id = models.CharField(max_length=128, null=True, blank=True)
    status = models.CharField(max_length=11, choices=PaymentAttemptStatus, default=PaymentAttemptStatus.DISPATCHING)
    amount = models.DecimalField(max_digits=36, decimal_places=3)
    currency = models.CharField(max_length=3)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    succeeded_at = models.DateTimeField(null=True, blank=True)
    failed_at = models.DateTimeField(null=True, blank=True)
    dispatch_attempts = models.PositiveIntegerField(default=0)
    dispatch_lease_until = models.DateTimeField(null=True, blank=True)
    next_reconcile_at = models.DateTimeField(null=True, blank=True)
    last_reconciled_at = models.DateTimeField(null=True, blank=True)
    reconciliation_attempts = models.PositiveIntegerField(default=0)
    reconciliation_lease_until = models.DateTimeField(null=True, blank=True)
    last_provider_status = models.CharField(max_length=64, blank=True, default="")
    failure_code = models.CharField(max_length=64, blank=True, default="")

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["order", "attempt_number"], name="payment_attempt_order_number_key"),
            models.UniqueConstraint(
                fields=["reservation"], condition=Q(status__in=UNRESOLVED_STATUSES),
                name="payment_attempt_one_unresolved",
            ),
            models.UniqueConstraint(
                fields=["reservation"], condition=Q(status=PaymentAttemptStatus.SUCCEEDED),
                name="payment_attempt_one_success",
            ),
            models.UniqueConstraint(
                fields=["provider", "provider_payment_id"], condition=Q(provider_payment_id__isnull=False),
                name="payment_attempt_provider_id_key",
            ),
            models.CheckConstraint(
                condition=Q(provider_payment_id__isnull=True) | ~Q(provider_payment_id=""),
                name="payment_attempt_provider_id_nonempty",
            ),
            models.CheckConstraint(condition=Q(status__in=PaymentAttemptStatus.values), name="payment_attempt_status_valid"),
            models.CheckConstraint(condition=Q(amount__gte=0), name="payment_attempt_amount_nonnegative"),
            models.CheckConstraint(condition=Q(attempt_number__gt=0), name="payment_attempt_number_positive"),
            models.CheckConstraint(
                condition=(
                    Q(status=PaymentAttemptStatus.SUCCEEDED, succeeded_at__isnull=False)
                    | (~Q(status=PaymentAttemptStatus.SUCCEEDED) & Q(succeeded_at__isnull=True))
                ),
                name="payment_attempt_succeeded_at",
            ),
            models.CheckConstraint(
                condition=(
                    Q(status=PaymentAttemptStatus.FAILED, failed_at__isnull=False)
                    | (~Q(status=PaymentAttemptStatus.FAILED) & Q(failed_at__isnull=True))
                ),
                name="payment_attempt_failed_at",
            ),
        ]
        indexes = [
            models.Index(
                fields=["next_reconcile_at"],
                condition=Q(status__in=RECONCILABLE_STATUSES, next_reconcile_at__isnull=False),
                name="payment_reconcile_due_idx",
            ),
            models.Index(
                fields=["dispatch_lease_until"],
                condition=Q(status=PaymentAttemptStatus.DISPATCHING, dispatch_lease_until__isnull=False),
                name="payment_dispatch_lease_idx",
            ),
            models.Index(
                fields=["reconciliation_lease_until"],
                condition=Q(status__in=RECONCILABLE_STATUSES, reconciliation_lease_until__isnull=False),
                name="payment_reconcile_lease_idx",
            ),
        ]
