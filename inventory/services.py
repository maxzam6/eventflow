import json
from functools import lru_cache
from pathlib import Path
from uuid import UUID, uuid4

from django.conf import settings
from redis import Redis
from redis.backoff import NoBackoff
from redis.exceptions import RedisError
from redis.retry import Retry

from .coordination import InventoryPaused

SCRIPT = Path(__file__).with_name("reservations.lua").read_text(encoding="utf-8")
PREFIX = "eventflow:inventory:v1"
MAX_QUANTITY = 2**31 - 1


class InventoryUnavailable(Exception):
    pass


def redis_client(url, timeout, *, decode_responses=False):
    return Redis.from_url(
        url,
        socket_timeout=timeout,
        socket_connect_timeout=timeout,
        retry=Retry(NoBackoff(), 0),
        decode_responses=decode_responses,
    )


@lru_cache(maxsize=8)
def redis_script(url, timeout):
    return redis_client(url, timeout).register_script(SCRIPT)


class Inventory:
    """Atomic Redis operations for one ticket type."""

    def __init__(self, ticket_type_id: int):
        if type(ticket_type_id) is not int or ticket_type_id < 1:
            raise ValueError("ticket_type_id must be a positive integer")
        self.ticket_type_id = ticket_type_id
        self.root = f"{PREFIX}:{{ticket_type:{ticket_type_id}}}"
        self.keys = [f"{self.root}:{suffix}" for suffix in ("stock", "reservations", "expiry")]
        self.keys.extend((f"{PREFIX}:requests", f"{PREFIX}:maintenance"))

    def _run(self, operation, *args):
        script = redis_script(settings.INVENTORY_REDIS_URL, settings.INVENTORY_REDIS_TIMEOUT)
        try:
            result = json.loads(script(keys=self.keys, args=(operation, *args)))
        except RedisError:
            raise InventoryUnavailable("Inventory Redis operation failed") from None
        if result["status"] == "MAINTENANCE":
            raise InventoryPaused("Inventory Redis writes are paused for recovery")
        return result

    def initialize(self, capacity: int) -> dict:
        if type(capacity) is not int or not 0 <= capacity <= MAX_QUANTITY:
            raise ValueError("capacity must be between 0 and 2147483647")
        return self._run("initialize", capacity)

    def available(self) -> int | None:
        return self._run("available").get("available")

    def reserve(self, request_id: UUID, *, user_id: int, quantity: int, ttl_ms: int) -> dict:
        if type(user_id) is not int or user_id < 1:
            raise ValueError("user_id must be a positive integer")
        if type(ttl_ms) is not int or not 1 <= ttl_ms <= MAX_QUANTITY:
            raise ValueError("ttl_ms must be between 1 and 2147483647")
        return self._run(
            "reserve", str(UUID(str(request_id))), str(uuid4()), self.ticket_type_id, user_id,
            quantity if type(quantity) is int and -MAX_QUANTITY <= quantity <= MAX_QUANTITY else "", ttl_ms,
        )

    def inspect_hold(self, reservation_id: UUID) -> dict:
        return self._run("inspect_hold", str(UUID(str(reservation_id))))

    def release(self, reservation_id: UUID, *, operation_id=None, quantity=None, expires_at_ms=None) -> dict:
        reservation_id = str(UUID(str(reservation_id)))
        if operation_id is None:
            return self._run("release", reservation_id)
        return self._run("release", reservation_id, str(UUID(str(operation_id))), quantity, expires_at_ms)

    def expire(self, reservation_id: UUID, *, operation_id: UUID, quantity: int, expires_at_ms: int) -> dict:
        return self._run(
            "expire", str(UUID(str(reservation_id))), str(UUID(str(operation_id))), quantity, expires_at_ms,
        )

    def consume(self, reservation_id: UUID, operation_id: UUID, authorization, *, first=False) -> dict:
        return self._run(
            "consume", str(reservation_id), str(operation_id), json.dumps(authorization), "first" if first else "replay",
        )

    def repair_consume_guard(self, reservation_id: UUID, operation_id: UUID, authorization) -> dict:
        return self._run("repair_consume_guard", str(reservation_id), str(operation_id), json.dumps(authorization))

    def clear_consume_guard(self, reservation_id: UUID, operation_id: UUID, authorization) -> dict:
        return self._run("clear_consume_guard", str(reservation_id), str(operation_id), json.dumps(authorization))

    def due_reservation_ids(self, *, limit: int = 100) -> list[str]:
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        return self._run("due", limit).get("reservation_ids") or []
