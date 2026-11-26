from django.db import transaction
from django.db.models.signals import post_save, pre_save
from django.dispatch import receiver
from django.utils import timezone

from .models import InventoryInitialization, TicketType
from .tasks import enqueue_inventory_initialization


@receiver(pre_save, sender=TicketType)
def remember_previous_activation(sender, instance, raw, using, update_fields, **kwargs):
    instance._was_active = None
    if not raw and instance.pk is not None and (update_fields is None or "is_active" in update_fields):
        instance._was_active = sender.objects.using(using).filter(pk=instance.pk).values_list(
            "is_active", flat=True,
        ).first()


@receiver(post_save, sender=TicketType)
def schedule_saved_ticket_type(sender, instance, created, raw, using, **kwargs):
    if raw or not (created or (instance.is_active and instance._was_active is False)):
        return
    ticket_type_id = instance.pk
    tasks = InventoryInitialization.objects.using(using)
    task, is_new = tasks.select_for_update().get_or_create(ticket_type_id=ticket_type_id)
    if task.status == InventoryInitialization.Status.RECOVERY_REQUIRED:
        return
    if not is_new and task.status != InventoryInitialization.Status.PENDING:
        task.status = InventoryInitialization.Status.PENDING
        task.attempt_count = 0
        task.next_retry_at = timezone.now()
        task.last_error = ""
        task.save(update_fields=["status", "attempt_count", "next_retry_at", "last_error"], using=using)
    transaction.on_commit(
        lambda: enqueue_inventory_initialization(ticket_type_id, using), using=using, robust=True,
    )
