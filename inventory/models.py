from uuid import uuid4

from django.conf import settings
from django.db import models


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

    def __str__(self):
        return self.name


class Reservation(models.Model):
    class Status(models.TextChoices):
        HELD = "HELD", "Held"
        RELEASED = "RELEASED", "Released"
        EXPIRED = "EXPIRED", "Expired"

    id = models.UUIDField(primary_key=True, default=uuid4, editable=False)
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.PROTECT, related_name="reservations")
    ticket_type = models.ForeignKey(TicketType, on_delete=models.PROTECT, related_name="reservations")
    request_id = models.UUIDField(unique=True)
    quantity = models.PositiveIntegerField()
    status = models.CharField(max_length=8, choices=Status, default=Status.HELD)
    expires_at = models.DateTimeField()
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.CheckConstraint(condition=models.Q(quantity__gt=0), name="reservation_quantity_positive"),
            models.CheckConstraint(
                condition=models.Q(status__in=["HELD", "RELEASED", "EXPIRED"]),
                name="reservation_status_valid",
            ),
        ]
        indexes = [
            models.Index(fields=["ticket_type", "status", "expires_at"], name="reservation_ticket_expiry_idx"),
        ]
