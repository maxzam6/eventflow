from uuid import uuid4

from django.conf import settings
from django.db import models, router
from django.utils import timezone

ADMISSION_SESSION_UNIQUE = "inventory_request_admission_session_unique"


M2_PROTOCOL = "M2"


class InventoryM2Gate(models.Model):
    id = models.PositiveSmallIntegerField(primary_key=True, default=1, editable=False)
    accepting = models.BooleanField(default=False)
    generation = models.UUIDField()
    writer_role = models.CharField(max_length=63)
    payment_role = models.CharField(max_length=63)
    verifier_role = models.CharField(max_length=63)
    redis_writer = models.CharField(max_length=63)
    rollout_digest = models.CharField(max_length=64)

    class Meta:
        constraints = [models.CheckConstraint(condition=models.Q(pk=1), name="inventory_m2_gate_singleton")]


class TicketType(models.Model):
    event = models.ForeignKey("events.Event", on_delete=models.CASCADE, related_name="ticket_types")
    name = models.CharField(max_length=200)
    price = models.DecimalField(max_digits=12, decimal_places=2)
    capacity = models.PositiveIntegerField()
    is_active = models.BooleanField(default=True)

    class Meta:
        constraints = [
            models.CheckConstraint(condition=models.Q(price__gte=0), name="ticket_type_price_nonnegative"),
        ]

    def save(self, *args, using=None, **kwargs):
        from .coordination import inventory_transaction

        using = using or router.db_for_write(type(self), instance=self)
        with inventory_transaction(using=using, require_open=False):
            return super().save(*args, using=using, **kwargs)

    def __str__(self):
        return self.name


class Reservation(models.Model):
    class Status(models.TextChoices):
        HELD = "HELD", "Held"
        RELEASED = "RELEASED", "Released"
        EXPIRED = "EXPIRED", "Expired"
        CONSUMED = "CONSUMED", "Consumed"

    id = models.UUIDField(primary_key=True, default=uuid4, editable=False)
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT, related_name="reservations")
    ticket_type = models.ForeignKey(TicketType, on_delete=models.PROTECT, related_name="reservations")
    request = models.OneToOneField(
        "InventoryRequest", on_delete=models.PROTECT, db_column="request_id", related_name="reservation",
    )
    payment_protocol = models.CharField(max_length=2, null=True, editable=False)
    quantity = models.PositiveIntegerField()
    status = models.CharField(max_length=8, choices=Status, default=Status.HELD)
    expires_at = models.DateTimeField()
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.CheckConstraint(condition=models.Q(quantity__gt=0), name="reservation_quantity_positive"),
            models.CheckConstraint(
                condition=models.Q(status__in=["HELD", "RELEASED", "EXPIRED", "CONSUMED"]),
                name="reservation_status_valid",
            ),
        ]
        indexes = [
            models.Index(fields=["ticket_type", "status", "expires_at"], name="reservation_ticket_expiry_idx"),
            models.Index(
                fields=["expires_at", "id"], condition=models.Q(status="HELD"), name="reservation_due_held_idx",
            ),
        ]


class ReservationExpiryIntent(models.Model):
    class Status(models.TextChoices):
        DISPATCHING = "DISPATCHING", "Dispatching"
        APPLIED = "APPLIED", "Applied"
        REJECTED = "REJECTED", "Rejected"

    operation_id = models.UUIDField(primary_key=True, default=uuid4, editable=False)
    reservation = models.OneToOneField(Reservation, on_delete=models.PROTECT, related_name="expiry_intent")
    status = models.CharField(max_length=11, choices=Status, default=Status.DISPATCHING)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        indexes = [
            models.Index(
                fields=["created_at", "operation_id"],
                condition=models.Q(status="DISPATCHING"),
                name="expiry_intent_pending_idx",
            ),
        ]
        constraints = [
            models.CheckConstraint(
                condition=models.Q(status__in=["DISPATCHING", "APPLIED", "REJECTED"]),
                name="reservation_expiry_intent_status_valid",
            ),
        ]


class InventoryRequest(models.Model):
    class Status(models.TextChoices):
        PENDING = "PENDING", "Pending"
        HELD = "HELD", "Held"
        INSUFFICIENT_STOCK = "INSUFFICIENT_STOCK", "Insufficient stock"

    request_id = models.UUIDField(primary_key=True)
    ticket_type = models.ForeignKey(TicketType, on_delete=models.PROTECT)
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT)
    quantity = models.PositiveIntegerField()
    ttl_ms = models.PositiveIntegerField()
    payment_protocol = models.CharField(max_length=2, null=True, editable=False)
    writer_generation = models.UUIDField(null=True, editable=False)
    status = models.CharField(max_length=18, choices=Status, default=Status.PENDING)
    result = models.JSONField(null=True, default=None)
    admission_session_id = models.CharField(max_length=43, null=True, editable=False)
    admission_expires_at = models.DateTimeField(null=True, editable=False)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [
            models.CheckConstraint(
                condition=models.Q(quantity__gt=0, ttl_ms__gt=0),
                name="inventory_request_positive_inputs",
            ),
            models.CheckConstraint(
                condition=(
                    models.Q(status="PENDING", result__isnull=True)
                    | models.Q(status__in=["HELD", "INSUFFICIENT_STOCK"], result__isnull=False)
                ),
                name="inventory_request_status_result",
            ),
            models.UniqueConstraint(fields=["admission_session_id"], name=ADMISSION_SESSION_UNIQUE),
            models.CheckConstraint(
                condition=(
                    models.Q(admission_session_id__isnull=True, admission_expires_at__isnull=True)
                    | (
                        models.Q(admission_session_id__isnull=False, admission_expires_at__isnull=False)
                        & ~models.Q(admission_session_id="")
                    )
                ),
                name="inventory_request_admission_pair",
            ),
        ]


class InventoryInitialization(models.Model):
    class Status(models.TextChoices):
        PENDING = "PENDING", "Pending"
        SUCCEEDED = "SUCCEEDED", "Succeeded"
        FAILED = "FAILED", "Failed"
        RECOVERY_REQUIRED = "RECOVERY_REQUIRED", "Recovery required"

    ticket_type = models.OneToOneField(TicketType, on_delete=models.CASCADE, primary_key=True)
    status = models.CharField(max_length=17, choices=Status, default=Status.PENDING)
    attempt_count = models.PositiveIntegerField(default=0)
    next_retry_at = models.DateTimeField(default=timezone.now)
    last_error = models.CharField(max_length=100, blank=True)
    initialized_at = models.DateTimeField(null=True, default=None)

    class Meta:
        indexes = [
            models.Index(fields=["status", "next_retry_at"], name="inventory_init_pending_idx"),
        ]


class InventoryControl(models.Model):
    id = models.PositiveSmallIntegerField(primary_key=True, default=1, editable=False)
    writes_paused = models.BooleanField(default=False)

    class Meta:
        constraints = [
            models.CheckConstraint(condition=models.Q(id=1), name="inventory_control_singleton"),
        ]
