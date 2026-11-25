import hashlib
import json
import logging
import math
import re
import secrets
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from time import perf_counter

from django.conf import settings
from django.core import signing
from django.core.exceptions import ImproperlyConfigured
from redis import Redis
from redis.backoff import NoBackoff
from redis.exceptions import RedisError
from redis.retry import Retry

logger = logging.getLogger("waiting_room")
SCRIPT = Path(__file__).with_name("dispatch.lua").read_text(encoding="utf-8")
TOKEN_SALT = "eventflow.waiting-room.admission.v3"
SESSION_ID = re.compile(r"[A-Za-z0-9_-]{43}")
IDEMPOTENCY_KEY = re.compile(r"[A-Za-z0-9._~-]{22,128}")


class WaitingRoomUnavailable(Exception):
    pass


class InvalidCredential(Exception):
    pass


@dataclass(frozen=True)
class AdmissionClaim:
    session_id: str
    lease_id: str
    expires_at: int


def decode_admission(event_id, user_id, token):
    if not token or len(token) > 1024:
        raise InvalidCredential
    try:
        payload = signing.loads(token, salt=TOKEN_SALT)
    except (signing.BadSignature, ValueError, TypeError):
        raise InvalidCredential from None
    if (
        not isinstance(payload, dict)
        or payload.get("event_id") != event_id
        or type(payload.get("user_id")) is not int
        or payload["user_id"] != user_id
        or not isinstance(payload.get("session_id"), str)
        or not SESSION_ID.fullmatch(payload["session_id"])
        or not isinstance(payload.get("lease_id"), str)
        or not SESSION_ID.fullmatch(payload["lease_id"])
        or type(payload.get("expires_at")) is not int
        or not 0 < payload["expires_at"] < 2**53
    ):
        raise InvalidCredential
    return AdmissionClaim(payload["session_id"], payload["lease_id"], payload["expires_at"])


@dataclass(frozen=True)
class Policy:
    capacity: int
    rate: float
    max_active: int
    idle_ttl_ms: int
    max_wait_ms: int
    lease_ttl_ms: int
    max_active_duration_ms: int
    batch: int
    replay_ttl_ms: int
    max_waiting: int

    @classmethod
    def configured(cls):
        policy = cls(
            capacity=settings.WAITING_ROOM_BUCKET_CAPACITY,
            rate=settings.WAITING_ROOM_ADMISSION_RATE,
            max_active=settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS,
            idle_ttl_ms=settings.WAITING_ROOM_WAITING_IDLE_TTL * 1000,
            max_wait_ms=settings.WAITING_ROOM_MAX_WAITING_DURATION * 1000,
            lease_ttl_ms=settings.WAITING_ROOM_ACTIVE_LEASE_TTL * 1000,
            max_active_duration_ms=settings.WAITING_ROOM_MAX_ACTIVE_DURATION * 1000,
            batch=settings.WAITING_ROOM_DISPATCH_BATCH_LIMIT,
            replay_ttl_ms=settings.WAITING_ROOM_REPLAY_TTL * 1000,
            max_waiting=settings.WAITING_ROOM_MAX_WAITING_SESSIONS,
        )
        if (
            not math.isfinite(policy.rate)
            or not 0 < policy.rate
            or min(
                policy.capacity, policy.max_active, policy.idle_ttl_ms, policy.max_wait_ms,
                policy.lease_ttl_ms, policy.max_active_duration_ms, policy.replay_ttl_ms, policy.max_waiting,
            ) < 1
            or not 1 <= policy.batch <= 1000
        ):
            raise ImproperlyConfigured("Waiting Room policy must be positive and batch must be 1–1000")
        return policy

    def redis_args(self):
        return (
            self.capacity, self.rate, self.max_active, self.idle_ttl_ms, self.max_wait_ms,
            self.lease_ttl_ms, self.batch, self.replay_ttl_ms, self.max_waiting,
            self.max_active_duration_ms,
        )


@lru_cache(maxsize=8)
def redis_script(url, timeout):
    client = Redis.from_url(
        url,
        socket_timeout=timeout,
        socket_connect_timeout=timeout,
        retry=Retry(NoBackoff(), 0),
        decode_responses=True,
    )
    return client.register_script(SCRIPT)


class WaitingRoom:
    def __init__(self, event_id, user_id):
        self.event_id = event_id
        self.user_id = user_id
        self.root = f"{settings.WAITING_ROOM_REDIS_PREFIX}:v3:{{event:{event_id}}}"
        self.keys = [f"{self.root}:{name}" for name in ("queue", "waiting", "active", "seq", "bucket")]
        self.policy = Policy.configured()

    def _run(self, operation, session_id, lease_id="", request_key="", claim_expiry=0):
        script = redis_script(settings.WAITING_ROOM_REDIS_URL, settings.WAITING_ROOM_REDIS_TIMEOUT)
        started = perf_counter()
        try:
            result = json.loads(script(
                keys=self.keys,
                args=(self.root, operation, session_id, lease_id, request_key, claim_expiry,
                      *self.policy.redis_args(), self.user_id),
            ))
        except RedisError as error:
            self._log(operation, started, redis_error=type(error).__name__)
            raise WaitingRoomUnavailable from None
        self._log(operation, started, state=result["status"], **{
            name: result[name] for name in (
                "queue_length", "waiting_users", "active_sessions", "admitted_users",
                "expired_waiting_sessions", "expired_active_leases",
            )
        })
        if result["status"] == "INVALID":
            raise InvalidCredential
        return result

    def _log(self, operation, started, **fields):
        logger.info(json.dumps({
            "metric": "waiting_room_redis",
            "event_id": self.event_id,
            "operation": operation,
            "redis_operation_ms": round((perf_counter() - started) * 1000, 3),
            "admission_rate": self.policy.rate,
            **fields,
        }))

    def join(self, key):
        digest = hashlib.sha256(key.encode("ascii")).hexdigest()
        return self._run("join", secrets.token_urlsafe(32), secrets.token_urlsafe(32), digest)

    def status(self, ticket):
        return self._run("status", ticket)

    def waiting_heartbeat(self, ticket):
        return self._run("waiting_heartbeat", ticket)

    def heartbeat(self, token):
        claim = decode_admission(self.event_id, self.user_id, token)
        return self._with_claim("heartbeat", claim)

    def leave(self, *, ticket=None, token=None):
        if ticket:
            return self._run("leave", ticket)
        return self._with_claim("leave", decode_admission(self.event_id, self.user_id, token))

    def verify_admission(self, token):
        """Require both a signed claim and a live lease before a protected operation."""
        claim = decode_admission(self.event_id, self.user_id, token)
        self._with_claim("validate", claim)
        return claim

    def _with_claim(self, operation, claim):
        return self._run(
            operation, claim.session_id, claim.lease_id, claim_expiry=claim.expires_at,
        )

    def issue_token(self, result):
        return signing.dumps({
            "event_id": self.event_id,
            "user_id": self.user_id,
            "session_id": result["session_id"],
            "lease_id": result["lease_id"],
            "expires_at": result["expires_at"],
        }, salt=TOKEN_SALT)
