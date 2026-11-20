import logging

from django.conf import settings
from django.core.cache import cache
from redis.exceptions import RedisError

from .models import Event

logger = logging.getLogger("waiting_room")
MISS = object()


class EventCacheUnavailable(Exception):
    pass


def event_cache_key(slug):
    return f"waiting-room:event:v2:{slug}"


def get_event_metadata(slug, *, populate=True):
    key = event_cache_key(slug)
    try:
        metadata = cache.get(key, MISS)
        if metadata is not MISS:
            return metadata
        metadata = Event.objects.filter(slug=slug).values(
            "id", "slug", "is_published", "waiting_room_enabled",
        ).first()
        if populate and not cache.add(key, metadata, timeout=settings.WAITING_ROOM_EVENT_CACHE_TTL):
            return cache.get(key, metadata)
        return metadata
    except RedisError as exc:
        logger.warning("Waiting Room event cache unavailable (%s)", type(exc).__name__)
        raise EventCacheUnavailable from None


def invalidate_event_metadata(slugs):
    try:
        cache.delete_many([event_cache_key(slug) for slug in slugs if slug is not None])
    except RedisError as exc:
        # The commit has already succeeded. Expiration bounds stale state after recovery.
        logger.warning("Waiting Room event cache invalidation failed (%s)", type(exc).__name__)
