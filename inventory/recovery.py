import json
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import timedelta
from uuid import UUID

from django.conf import settings
from django.db import transaction
from django.db.models.functions import Coalesce
from django.utils import timezone

from . import services
from .coordination import recovery_lock
from .models import InventoryControl, InventoryInitialization, InventoryRequest, Reservation, TicketType
from .reservation_service import EPOCH

BATCH_SIZE = 200
OPEN_WRITES = """
if redis.call('GET', KEYS[1]) ~= 'rebuilding' then
    return -1
end
local first_deadline = tonumber(ARGV[1])
if first_deadline > 0 then
    local time = redis.call('TIME')
    local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
    if first_deadline <= now_ms then
        return 0
    end
end
return redis.call('DEL', KEYS[1])
"""


class RecoveryError(Exception):
    pass


@dataclass
class RebuildPlan:
    stock: dict = field(default_factory=dict)
    reservations: dict = field(default_factory=lambda: defaultdict(dict))
    expiry: dict = field(default_factory=lambda: defaultdict(dict))
    requests: dict = field(default_factory=dict)
    expired: list = field(default_factory=list)
    pending: int = 0

    def report(self):
        return {
            "ticket_types": len(self.stock),
            "available_by_ticket_type": self.stock,
            "reservations": sum(map(len, self.reservations.values())),
            "active_holds": sum(map(len, self.expiry.values())),
            "confirmed_requests": len(self.requests),
            "pending_requests": self.pending,
            "expired_holds": len(self.expired),
        }


def prepare_rebuild(ticket_type_id, *, using="default"):
    """Read the durable inputs for one ticket type."""
    ticket_type = TicketType.objects.using(using).only("capacity").get(pk=ticket_type_id)
    reservations = Reservation.objects.using(using).filter(ticket_type_id=ticket_type_id)
    return {
        "ticket_type_id": ticket_type.pk,
        "capacity": ticket_type.capacity,
        "reservations": list(reservations.order_by("created_at", "pk").values(
            "id", "user_id", "request_id", "quantity", "status", "expires_at", "created_at",
        )),
    }


def rebuild_inventory(*, confirm=False, using="default"):
    """Validate a recovery plan or rebuild the inventory namespace offline."""
    with services.redis_client(
        settings.INVENTORY_REDIS_URL, settings.INVENTORY_REDIS_TIMEOUT, decode_responses=True,
    ) as redis, recovery_lock(using=using):
        if not confirm:
            return _build_plan(redis, using).report()
        return _replace_inventory(redis, using)


def _build_plan(redis, using):
    seconds, microseconds = redis.time()
    now_ms = seconds * 1000 + microseconds // 1000
    plan = RebuildPlan()
    plan.stock = dict(TicketType.objects.using(using).values_list("pk", "capacity"))
    seen_reservations = {}
    consumed_ids = set()
    for row in Reservation.objects.using(using).iterator(chunk_size=BATCH_SIZE):
        ticket = row.ticket_type_id
        reservation_id = str(row.pk)
        status = row.status
        expires_at_ms = (row.expires_at - EPOCH) // timedelta(milliseconds=1)
        if status == Reservation.Status.HELD and expires_at_ms <= now_ms:
            status = Reservation.Status.EXPIRED
            plan.expired.append(row.pk)
        if status in (Reservation.Status.HELD, Reservation.Status.CONSUMED):
            plan.stock[ticket] -= row.quantity
        if status == Reservation.Status.CONSUMED:
            consumed_ids.add(reservation_id)
        if status == Reservation.Status.HELD:
            plan.expiry[ticket][reservation_id] = expires_at_ms
        plan.reservations[ticket][reservation_id] = {
            "status": status, "reservation_id": reservation_id, "quantity": row.quantity,
            "expires_at_ms": expires_at_ms,
        }
        seen_reservations[row.request_id] = (
            str(row.pk), str(ticket), str(row.user_id), row.quantity, expires_at_ms,
        )
    for ticket, available in plan.stock.items():
        if available < 0:
            raise RecoveryError(f"Durable reservations exceed capacity for ticket type {ticket}")
        for reservation in plan.reservations[ticket].values():
            reservation["available"] = available

    pending = {}
    for row in InventoryRequest.objects.using(using).iterator(chunk_size=BATCH_SIZE):
        request_id = str(row.pk)
        fingerprint = {
            "ticket_type_id": str(row.ticket_type_id), "user_id": str(row.user_id),
            "quantity": row.quantity, "ttl_ms": row.ttl_ms,
        }
        if row.status == InventoryRequest.Status.PENDING:
            if row.pk in seen_reservations:
                raise RecoveryError("A PENDING request already has a durable reservation")
            pending[request_id] = fingerprint
            continue
        result = row.result
        if not isinstance(result, dict) or result.get("status") != row.status:
            raise RecoveryError("A confirmed request lacks its original result")
        if row.status == InventoryRequest.Status.HELD:
            expected = (
                result.get("reservation_id"), str(row.ticket_type_id), str(row.user_id),
                row.quantity, result.get("expires_at_ms"),
            )
            if seen_reservations.get(row.pk) != expected or result.get("quantity") != row.quantity:
                raise RecoveryError("A confirmed hold disagrees with its durable reservation")
        elif row.pk in seen_reservations:
            raise RecoveryError("An insufficient-stock request has a durable reservation")
        plan.requests[request_id] = json.dumps({**fingerprint, "result": json.dumps(result)})
    plan.pending = len(pending)
    _check_existing_redis(redis, plan, pending, {row[0] for row in seen_reservations.values()}, consumed_ids)
    return plan


def _check_existing_redis(redis, plan, pending, durable_reservation_ids, consumed_ids):
    """Refuse to overwrite live Stage 4A records that never went through the journal."""
    pending_reservations = set()
    for request_id, value in redis.hscan_iter(f"{services.PREFIX}:requests"):
        if request_id in plan.requests:
            continue
        if request_id not in pending:
            raise RecoveryError("Redis contains unjournaled requests. Reconcile legacy requests before recovery.")
        request = json.loads(value)
        if any(request.get(field) != value for field, value in pending[request_id].items()):
            raise RecoveryError("A Redis request disagrees with its durable PENDING inputs")
        result = json.loads(request["result"])
        if result["status"] == InventoryRequest.Status.HELD:
            pending_reservations.add(result["reservation_id"])

    known_ids = durable_reservation_ids | pending_reservations
    for key in redis.scan_iter(match=f"{services.PREFIX}:*:reservations"):
        for reservation_id, value in redis.hscan_iter(key):
            if reservation_id not in known_ids:
                raise RecoveryError("Redis contains unjournaled reservations. Reconcile them before recovery.")
            record = json.loads(value)
            if record["status"] == Reservation.Status.CONSUMED and reservation_id not in consumed_ids:
                raise RecoveryError("A consumed Redis reservation lacks a durable CONSUMED record")


def _replace_inventory(redis, using):
    control = InventoryControl.objects.using(using)
    control.update_or_create(pk=1, defaults={"writes_paused": True})
    gate = f"{services.PREFIX}:maintenance"
    # The committed PostgreSQL pause survives Redis outages and interrupted rebuilds.
    redis.set(gate, "rebuilding")
    with transaction.atomic(using=using):
        plan = _build_plan(redis, using)
        _write_plan(redis, plan, gate)
        _verify_plan(redis, plan)
        Reservation.objects.using(using).filter(pk__in=plan.expired).update(status=Reservation.Status.EXPIRED)
        _mark_initialized(plan.stock, using)
    first_deadline = min((deadline for ticket in plan.expiry.values() for deadline in ticket.values()), default=0)
    opened = redis.eval(OPEN_WRITES, 1, gate, first_deadline)
    if opened == -1:
        raise RecoveryError("Redis maintenance marker disappeared during recovery")
    if opened != 1:
        raise RecoveryError("A hold expired during verification. Rerun recovery to refresh the snapshot.")
    control.filter(pk=1).update(writes_paused=False)
    return plan.report()


def _write_plan(redis, plan, gate):
    keys = sorted(set(redis.scan_iter(match=f"{services.PREFIX}:*")) - {gate})
    for offset in range(0, len(keys), BATCH_SIZE):
        redis.unlink(*keys[offset:offset + BATCH_SIZE])

    for ticket_id, available in plan.stock.items():
        stock, reservations, expiry, _, _ = services.Inventory(ticket_id).keys
        with redis.pipeline(transaction=False) as pipe:
            if plan.reservations[ticket_id]:
                pipe.hset(reservations, mapping={
                    key: json.dumps(value) for key, value in plan.reservations[ticket_id].items()
                })
            if plan.expiry[ticket_id]:
                pipe.zadd(expiry, plan.expiry[ticket_id])
            pipe.set(stock, available)
            pipe.execute()
    requests = list(plan.requests)
    for offset in range(0, len(requests), BATCH_SIZE):
        batch = requests[offset:offset + BATCH_SIZE]
        redis.hset(f"{services.PREFIX}:requests", mapping={key: plan.requests[key] for key in batch})


def _verify_plan(redis, plan):
    for ticket_id, available in plan.stock.items():
        stock, reservations, expiry, _, _ = services.Inventory(ticket_id).keys
        with redis.pipeline(transaction=False) as pipe:
            pipe.get(stock)
            pipe.hgetall(reservations)
            pipe.zrange(expiry, 0, -1, withscores=True)
            count, reserved, deadlines = pipe.execute()
        if (
            count != str(available)
            or {key: json.loads(value) for key, value in reserved.items()} != plan.reservations[ticket_id]
            or dict(deadlines) != plan.expiry[ticket_id]
        ):
            raise RecoveryError(f"Redis verification failed for ticket type {ticket_id}")
    if redis.hgetall(f"{services.PREFIX}:requests") != plan.requests:
        raise RecoveryError("Redis request index verification failed")


def _mark_initialized(stock, using):
    now = timezone.now()
    tasks = InventoryInitialization.objects.using(using)
    tasks.bulk_create(
        [InventoryInitialization(ticket_type_id=ticket_id) for ticket_id in stock],
        ignore_conflicts=True,
    )
    tasks.filter(pk__in=stock).update(
        status=InventoryInitialization.Status.SUCCEEDED,
        last_error="", initialized_at=Coalesce("initialized_at", now),
    )
