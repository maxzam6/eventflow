from django.db import transaction
from django.db.models.signals import post_save, pre_save
from django.dispatch import receiver

from .models import Reservation, TicketType
from .services import Inventory


def initialize_ticket_type(ticket_type_id, *, using="default"):
    capacity = TicketType.objects.using(using).filter(pk=ticket_type_id).values_list("capacity", flat=True).first()
    if capacity is None:
        return None
    inventory = Inventory(ticket_type_id)
    if Reservation.objects.using(using).filter(ticket_type_id=ticket_type_id).exists():
        available = inventory.available()
        if available is None:
            return {"status": "RECOVERY_REQUIRED"}
        return {"status": "ALREADY_INITIALIZED", "available": available}
    return inventory.initialize(capacity)


@receiver(pre_save, sender=TicketType)
def remember_previous_activation(sender, instance, raw, using, update_fields, **kwargs):
    instance._was_active = None
    if not raw and instance.pk is not None and (update_fields is None or "is_active" in update_fields):
        instance._was_active = sender.objects.using(using).filter(pk=instance.pk).values_list(
            "is_active", flat=True,
        ).first()


@receiver(post_save, sender=TicketType)
def initialize_saved_ticket_type(sender, instance, created, raw, using, **kwargs):
    if not raw and (created or (instance.is_active and instance._was_active is False)):
        ticket_type_id = instance.pk
        transaction.on_commit(
            lambda: initialize_ticket_type(ticket_type_id, using=using), using=using, robust=True,
        )
