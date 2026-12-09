from uuid import uuid4

from django.db import models
from django.db.models import Q
from django.utils import timezone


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


class PaymentProviderAccount(models.Model):
    provider = models.CharField(max_length=32)
    environment = models.CharField(max_length=32)
    merchant_account_key = models.CharField(max_length=128)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["provider", "environment", "merchant_account_key"], name="payment_account_identity",
            ),
            models.UniqueConstraint(fields=["id", "provider"], name="payment_account_id_provider"),
            models.CheckConstraint(
                condition=~Q(provider="") & ~Q(environment="") & ~Q(merchant_account_key=""),
                name="payment_account_nonempty",
            ),
        ]


class PaymentDispatchGate(models.Model):
    id = models.PositiveSmallIntegerField(primary_key=True, default=1, editable=False)
    enabled = models.BooleanField(default=False)

    class Meta:
        constraints = [models.CheckConstraint(condition=Q(pk=1), name="payment_dispatch_gate_singleton")]


class PaymentAttempt(models.Model):
    # The same UUID is used as the idempotency key at the provider.
    id = models.UUIDField(primary_key=True, default=uuid4, editable=False)
    order = models.ForeignKey("orders.Order", on_delete=models.PROTECT, related_name="payment_attempts", db_index=False)
    reservation = models.ForeignKey("inventory.Reservation", on_delete=models.PROTECT, related_name="payment_attempts")
    payment_protocol = models.CharField(max_length=2, null=True, editable=False)
    attempt_number = models.PositiveIntegerField()
    provider = models.CharField(max_length=32)
    provider_account_ref = models.ForeignKey(
        PaymentProviderAccount, null=True, blank=True, on_delete=models.PROTECT,
    )
    provider_payment_id = models.CharField(max_length=128, null=True, blank=True)
    provider_dispatch_started_at = models.DateTimeField(null=True, blank=True)
    provider_acceptance_deadline = models.DateTimeField(null=True, blank=True)
    provider_dispatch_amount = models.CharField(max_length=36, null=True, blank=True)
    provider_dispatch_currency = models.CharField(max_length=3, null=True, blank=True)
    provider_conversion_version = models.CharField(max_length=16, null=True, blank=True)
    status = models.CharField(max_length=11, choices=PaymentAttemptStatus, default=PaymentAttemptStatus.DISPATCHING)
    amount = models.DecimalField(max_digits=36, decimal_places=3)
    currency = models.CharField(max_length=3)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    succeeded_at = models.DateTimeField(null=True, blank=True)
    failed_at = models.DateTimeField(null=True, blank=True)
    dispatch_attempts = models.PositiveIntegerField(default=0)
    dispatch_lease_until = models.DateTimeField(null=True, blank=True)
    dispatch_lease_token = models.UUIDField(null=True, blank=True)
    next_reconcile_at = models.DateTimeField(null=True, blank=True)
    last_reconciled_at = models.DateTimeField(null=True, blank=True)
    reconciliation_attempts = models.PositiveIntegerField(default=0)
    reconciliation_lease_until = models.DateTimeField(null=True, blank=True)
    reconciliation_lease_token = models.UUIDField(null=True, blank=True)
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
                fields=["provider", "provider_payment_id"],
                condition=Q(provider_payment_id__isnull=False, provider_account_ref__isnull=True),
                name="payment_attempt_provider_id_key",
            ),
            models.UniqueConstraint(
                fields=["provider_account_ref", "provider_payment_id"],
                condition=Q(provider_payment_id__isnull=False, provider_account_ref__isnull=False),
                name="payment_attempt_account_payment_id",
            ),
            models.CheckConstraint(
                condition=(
                    Q(
                        provider_dispatch_started_at__isnull=True, provider_acceptance_deadline__isnull=True,
                        provider_dispatch_amount__isnull=True, provider_dispatch_currency__isnull=True,
                        provider_conversion_version__isnull=True,
                    )
                    | Q(
                        provider_dispatch_started_at__isnull=False, provider_acceptance_deadline__isnull=False,
                        provider_dispatch_amount__isnull=False, provider_dispatch_currency__isnull=False,
                        provider_conversion_version__isnull=False, provider_account_ref__isnull=False,
                        provider_dispatch_currency=models.F("currency"),
                        provider_acceptance_deadline__gt=models.F("provider_dispatch_started_at"),
                        provider_dispatch_amount__regex=r"^(0|[1-9][0-9]*)$",
                    )
                ),
                name="payment_attempt_dispatch_terms",
            ),
            models.CheckConstraint(
                condition=(
                    Q(dispatch_lease_until__isnull=True, dispatch_lease_token__isnull=True)
                    | Q(dispatch_lease_until__isnull=False, dispatch_lease_token__isnull=False)
                ),
                name="payment_attempt_dispatch_lease",
            ),
            models.CheckConstraint(
                condition=(
                    Q(reconciliation_lease_until__isnull=True, reconciliation_lease_token__isnull=True)
                    | Q(reconciliation_lease_until__isnull=False, reconciliation_lease_token__isnull=False)
                ),
                name="payment_attempt_query_lease",
            ),
            models.CheckConstraint(
                condition=Q(dispatch_lease_until__isnull=True) | Q(reconciliation_lease_until__isnull=True),
                name="payment_attempt_one_lease",
            ),
            models.CheckConstraint(
                condition=Q(provider_payment_id__isnull=True) | ~Q(provider_payment_id=""),
                name="payment_attempt_provider_id_nonempty",
            ),
            models.CheckConstraint(
                condition=(
                    ~Q(provider="eventflow-emulator") | Q(provider_payment_id__isnull=True)
                    | Q(
                        provider_account_ref__isnull=False, provider_dispatch_started_at__isnull=False,
                        provider_payment_id__regex=r"^emu_[0-9a-f]{32}$",
                    )
                ),
                name="payment_emulator_id_valid",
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


class PaymentCaptureObservation(models.Model):
    # Minimal Emulator evidence awaiting the future M2 handoff.
    payment_attempt = models.OneToOneField(PaymentAttempt, on_delete=models.PROTECT)
    provider_account = models.ForeignKey(PaymentProviderAccount, on_delete=models.PROTECT)
    provider_collection_id = models.CharField(max_length=128)
    amount = models.DecimalField(max_digits=36, decimal_places=3)
    currency = models.CharField(max_length=3)
    observed_at = models.DateTimeField()

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["provider_account", "provider_collection_id"], name="payment_observation_collection_key",
            ),
        ]


class PaymentCaptureConflict(models.Model):
    payment_attempt = models.ForeignKey(PaymentAttempt, on_delete=models.PROTECT, related_name="capture_conflicts")
    provider_account = models.ForeignKey(PaymentProviderAccount, on_delete=models.PROTECT)
    provider_collection_id = models.CharField(max_length=128)
    observed_at = models.DateTimeField()

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["payment_attempt", "provider_collection_id"], name="payment_m2_conflict_key"),
        ]


class PaymentCollectionEvidence(models.Model):
    id = models.UUIDField(primary_key=True, default=uuid4, editable=False)
    observation = models.OneToOneField(PaymentCaptureObservation, on_delete=models.PROTECT)
    provider_account = models.ForeignKey(PaymentProviderAccount, on_delete=models.PROTECT)
    provider_collection_id = models.CharField(max_length=128)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["provider_account", "provider_collection_id"], name="payment_m2_collection_key"),
            models.CheckConstraint(condition=Q(provider_collection_id__regex=r"^emu_[0-9a-f]{32}$"),
                                   name="payment_m2_collection_id"),
        ]


class PaymentSuccessIntent(models.Model):
    class Status(models.TextChoices):
        PREPARED = "PREPARED", "Prepared"
        DISPATCHING = "DISPATCHING", "Dispatching"
        APPLIED = "APPLIED", "Applied"
        COMPENSATION_REQUIRED = "COMPENSATION_REQUIRED", "Compensation required"

    id = models.UUIDField(primary_key=True, default=uuid4, editable=False)
    payment_attempt = models.OneToOneField(PaymentAttempt, on_delete=models.PROTECT)
    order = models.ForeignKey("orders.Order", on_delete=models.PROTECT)
    reservation = models.ForeignKey("inventory.Reservation", on_delete=models.PROTECT)
    collection_evidence = models.OneToOneField(PaymentCollectionEvidence, on_delete=models.PROTECT)
    status = models.CharField(max_length=21, choices=Status, default=Status.PREPARED)
    operation_id = models.UUIDField(null=True, unique=True, editable=False)
    authorization = models.JSONField(null=True, editable=False)
    authorizing_xid = models.TextField(null=True, editable=False)
    applied_receipt = models.OneToOneField("PaymentReceiptVerification", null=True, on_delete=models.PROTECT)
    freeze_reason = models.CharField(max_length=64, default="", blank=True)
    next_action_at = models.DateTimeField(default=timezone.now)
    guard_cleared_at = models.DateTimeField(null=True, editable=False)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["reservation"], condition=Q(status__in=["DISPATCHING", "APPLIED"]),
                                    name="payment_m2_one_authorization"),
            models.UniqueConstraint(fields=["operation_id", "reservation"], name="payment_m2_authorization_key"),
            models.CheckConstraint(
                condition=(
                    Q(status__in=["PREPARED", "COMPENSATION_REQUIRED"], operation_id__isnull=True,
                      authorization__isnull=True, authorizing_xid__isnull=True, applied_receipt__isnull=True)
                    | Q(status="DISPATCHING", operation_id__isnull=False, authorization__isnull=False,
                        authorizing_xid__isnull=False, applied_receipt__isnull=True)
                    | Q(status="APPLIED", operation_id__isnull=False, authorization__isnull=False,
                        authorizing_xid__isnull=False, applied_receipt__isnull=False)
                ),
                name="payment_m2_intent_fields",
            ),
        ]
        indexes = [
            models.Index(fields=["next_action_at", "id"], condition=Q(freeze_reason="", guard_cleared_at__isnull=True),
                         name="payment_m2_confirm_backlog"),
        ]


class PaymentReceiptVerification(models.Model):
    operation_id = models.UUIDField(primary_key=True, editable=False)
    reservation = models.ForeignKey("inventory.Reservation", on_delete=models.PROTECT)
    source = models.CharField(max_length=16)
    canonical_version = models.PositiveSmallIntegerField()
    payload = models.JSONField()
    payload_hash = models.CharField(max_length=64)
    executed_at_ms = models.BigIntegerField()
    verified_at = models.DateTimeField()

    class Meta:
        constraints = [
            # Offline receipt publication stays closed until the epoch and recovery role are approved.
            models.CheckConstraint(condition=Q(source="REDIS_EXECUTION", canonical_version=1, executed_at_ms__gte=0,
                                               payload_hash__regex=r"^[0-9a-f]{64}$"), name="payment_m2_online_receipt"),
        ]


def unresolved_capture(reservation_id, using, *, exclude_attempt=None):
    observations = PaymentCaptureObservation.objects.using(using).filter(payment_attempt__reservation_id=reservation_id)
    conflicts = PaymentCaptureConflict.objects.using(using).filter(payment_attempt__reservation_id=reservation_id)
    if exclude_attempt is not None:
        observations = observations.exclude(payment_attempt_id=exclude_attempt)
        conflicts = conflicts.exclude(payment_attempt_id=exclude_attempt)
    return observations.exists() or conflicts.exists()


def nonfailed_payment_attempts(using):
    return PaymentAttempt.objects.using(using).exclude(status=PaymentAttemptStatus.FAILED)


class PaymentDispatchOutboxStatus(models.TextChoices):
    PENDING = "PENDING", "Pending"
    PUBLISHING = "PUBLISHING", "Publishing"
    PUBLISHED = "PUBLISHED", "Published"


class PaymentDispatchOutbox(models.Model):
    id = models.UUIDField(primary_key=True, default=uuid4, editable=False)
    payment_attempt = models.OneToOneField(PaymentAttempt, on_delete=models.PROTECT, related_name="dispatch_outbox")
    status = models.CharField(
        max_length=10, choices=PaymentDispatchOutboxStatus, default=PaymentDispatchOutboxStatus.PENDING,
    )
    publish_attempts = models.PositiveIntegerField(default=0)
    next_attempt_at = models.DateTimeField(default=timezone.now)
    # This lease guards broker publication. PaymentAttempt.dispatch_lease_until guards worker execution.
    publish_lease_until = models.DateTimeField(null=True, blank=True)
    publish_lease_token = models.UUIDField(null=True, blank=True)
    # Broker acceptance leaves this timestamp available even if the message needs to be published again.
    published_at = models.DateTimeField(null=True, blank=True)
    last_error = models.CharField(max_length=255, blank=True, default="", help_text="Safe error summary only.")
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [
            models.CheckConstraint(
                condition=Q(status__in=PaymentDispatchOutboxStatus.values),
                name="payment_outbox_status_valid",
            ),
            models.CheckConstraint(
                condition=(
                    Q(
                        status=PaymentDispatchOutboxStatus.PUBLISHING,
                        publish_lease_until__isnull=False,
                        publish_lease_token__isnull=False,
                    )
                    | (
                        ~Q(status=PaymentDispatchOutboxStatus.PUBLISHING)
                        & Q(publish_lease_until__isnull=True, publish_lease_token__isnull=True)
                    )
                ),
                name="payment_outbox_publish_lease",
            ),
            models.CheckConstraint(
                condition=~Q(status=PaymentDispatchOutboxStatus.PUBLISHED) | Q(published_at__isnull=False),
                name="payment_outbox_published_at",
            ),
        ]
        indexes = [
            models.Index(
                fields=["next_attempt_at", "created_at", "id"],
                condition=Q(status=PaymentDispatchOutboxStatus.PENDING),
                name="payment_outbox_pending_idx",
            ),
            models.Index(
                fields=["next_attempt_at", "created_at", "id"],
                condition=Q(status=PaymentDispatchOutboxStatus.PUBLISHED),
                name="payment_outbox_redelivery_idx",
            ),
            models.Index(
                fields=["publish_lease_until", "created_at", "id"],
                condition=Q(status=PaymentDispatchOutboxStatus.PUBLISHING),
                name="payment_outbox_lease_idx",
            ),
            models.Index(
                fields=["published_at", "created_at", "id"],
                condition=Q(status=PaymentDispatchOutboxStatus.PUBLISHED),
                name="payment_outbox_published_idx",
            ),
        ]
