from uuid import uuid4

from django.conf import settings
from django.db import models
from django.db.models import F, Q


class PurchaseRequest(models.Model):
    class Status(models.TextChoices):
        CURRENT = "CURRENT", "Current"
        SUPERSEDED = "SUPERSEDED", "Superseded"

    request_id = models.UUIDField(primary_key=True, default=uuid4, editable=False)
    reservation = models.ForeignKey("inventory.Reservation", on_delete=models.PROTECT, related_name="purchase_requests")
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT)
    event = models.ForeignKey("events.Event", on_delete=models.PROTECT)
    ticket_type = models.ForeignKey("inventory.TicketType", on_delete=models.PROTECT)
    product_name = models.CharField(max_length=200)
    quantity = models.PositiveIntegerField()
    original_unit_price = models.DecimalField(max_digits=12, decimal_places=2)
    original_currency = models.CharField(max_length=3)
    target_currency = models.CharField(max_length=3)
    exchange_rate = models.DecimalField(max_digits=24, decimal_places=12)
    rate_source = models.CharField(max_length=32)
    rate_at = models.DateTimeField()
    quoted_at = models.DateTimeField()
    quote_expires_at = models.DateTimeField()
    rounding_mode = models.CharField(max_length=16)
    currency_places = models.PositiveSmallIntegerField()
    final_amount = models.DecimalField(max_digits=36, decimal_places=3)
    revision_number = models.PositiveIntegerField()
    previous_request = models.OneToOneField("self", on_delete=models.PROTECT, null=True, related_name="next_revision")
    source_request = models.ForeignKey("self", on_delete=models.PROTECT, null=True, related_name="copied_revisions")
    idempotency_key = models.UUIDField()
    status = models.CharField(max_length=10, choices=Status, default=Status.CURRENT)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["reservation", "revision_number"], name="purchase_revision_unique"),
            models.UniqueConstraint(fields=["reservation", "idempotency_key"], name="purchase_idempotency_unique"),
            models.UniqueConstraint(
                fields=["reservation"], condition=Q(status="CURRENT"), name="purchase_current_unique",
            ),
            models.CheckConstraint(
                condition=Q(status__in=["CURRENT", "SUPERSEDED"]), name="purchase_status_valid",
            ),
            models.CheckConstraint(
                condition=(
                    Q(revision_number=1, previous_request__isnull=True, source_request__isnull=True)
                    | Q(revision_number__gt=1, previous_request__isnull=False, source_request__isnull=False)
                ),
                name="purchase_revision_links",
            ),
            models.CheckConstraint(
                condition=Q(
                    quantity__gt=0, original_unit_price__gte=0, exchange_rate__gt=0,
                    final_amount__gte=0, currency_places__lte=3,
                ),
                name="purchase_amounts_valid",
            ),
            models.CheckConstraint(
                condition=Q(rate_at__lte=F("quoted_at"), quote_expires_at__gt=F("quoted_at")),
                name="purchase_quote_window_valid",
            ),
        ]
