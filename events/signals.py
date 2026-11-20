from django.db import transaction
from django.db.models.signals import post_delete, post_save, pre_save
from django.dispatch import receiver

from .metadata import invalidate_event_metadata
from .models import Event


@receiver(pre_save, sender=Event)
def remember_previous_slug(sender, instance, raw, using, **kwargs):
    instance._previous_waiting_room_slug = None
    if not raw and instance.pk is not None:
        instance._previous_waiting_room_slug = (
            sender.objects.using(using).filter(pk=instance.pk).values_list("slug", flat=True).first()
        )


@receiver(post_save, sender=Event)
def invalidate_saved_event(sender, instance, raw, using, **kwargs):
    if not raw:
        slugs = {instance.slug, instance._previous_waiting_room_slug}
        transaction.on_commit(lambda: invalidate_event_metadata(slugs), using=using)


@receiver(post_delete, sender=Event)
def invalidate_deleted_event(sender, instance, using, **kwargs):
    slug = instance.slug
    transaction.on_commit(lambda: invalidate_event_metadata({slug}), using=using)
