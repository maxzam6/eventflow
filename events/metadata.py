import logging
from random import uniform
from secrets import token_hex
from time import monotonic, sleep

from django.conf import settings
from django.core.cache import cache
from redis.exceptions import RedisError

from .models import Event

logger = logging.getLogger("waiting_room")
MISS = object()

# Invalidation deletes the value and its fill lock together. An invalidated or
# expired owner can neither publish a stale value nor release a successor's lock.
FINISH_FILL = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
    return 0
end
if ARGV[2] then
    redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3])
end
return redis.call('DEL', KEYS[1])
"""


class EventCacheUnavailable(Exception):
    pass


class EventCacheBusy(Exception):
    pass


def event_cache_key(slug):
    return f"waiting-room:event:v2:{slug}"


def fill_lock_key(key):
    return f"{key}:fill"


def _read_event_metadata(slug):
    return Event.objects.filter(slug=slug).values(
        "id", "slug", "is_published", "waiting_room_enabled",
    ).first()


def _fill_event_metadata(client, key, redis_key, lock, slug, owner):
    published = False
    try:
        metadata = cache.get(key, MISS)
        if metadata is not MISS:
            return metadata
        metadata = _read_event_metadata(slug)
        # Match the configured Django RedisCache serializer for ordinary cache reads.
        payload = cache._cache._serializer.dumps(metadata)
        published = bool(client.eval(
            FINISH_FILL, 2, lock, redis_key, owner, payload, settings.WAITING_ROOM_EVENT_CACHE_TTL,
        ))
        return metadata if published else MISS
    finally:
        if not published:
            client.eval(FINISH_FILL, 1, lock, owner)


def get_event_metadata(slug):
    key = event_cache_key(slug)
    try:
        metadata = cache.get(key, MISS)
        if metadata is not MISS:
            return metadata

        owner = token_hex(16)
        redis_key = cache.make_key(key)
        lock = cache.make_key(fill_lock_key(key))
        client = cache._cache.get_client(lock, write=True)
        deadline = monotonic() + settings.WAITING_ROOM_EVENT_CACHE_WAIT_MS / 1000
        while True:
            if client.set(lock, owner, nx=True, px=settings.WAITING_ROOM_EVENT_CACHE_LOCK_TTL_MS):
                metadata = _fill_event_metadata(client, key, redis_key, lock, slug, owner)
                if metadata is not MISS:
                    return metadata

            remaining = deadline - monotonic()
            if remaining <= 0:
                raise EventCacheBusy
            sleep(min(remaining, uniform(0.010, 0.025)))
            metadata = cache.get(key, MISS)
            if metadata is not MISS:
                return metadata
            if monotonic() >= deadline:
                raise EventCacheBusy
    except RedisError as exc:
        logger.warning("Waiting Room event cache unavailable (%s)", type(exc).__name__)
        raise EventCacheUnavailable from None


def invalidate_event_metadata(slugs):
    keys = [event_cache_key(slug) for slug in slugs if slug is not None]
    try:
        # Django RedisCache.delete_many issues a single DEL on the shared primary.
        cache.delete_many(keys + [fill_lock_key(key) for key in keys])
    except RedisError as exc:
        # The commit has already succeeded. Expiration bounds stale state after recovery.
        logger.warning("Waiting Room event cache invalidation failed (%s)", type(exc).__name__)
