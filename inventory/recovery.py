import json
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import timedelta
from uuid import UUID, uuid4

from django.conf import settings
from django.db import transaction
from django.db.models import Exists, OuterRef
from django.db.models.functions import Coalesce
from django.utils import timezone

from payments.models import PaymentSuccessIntent
from orders.models import OrderReleaseIntent, OrderStatus
from orders.release_intents import expire_orders, persist_release
from payments.models import nonfailed_payment_attempts

from . import services
from .coordination import recovery_lock
from .models import InventoryControl, InventoryInitialization, InventoryRequest, Reservation, ReservationExpiryIntent, TicketType
from .relation_checks import EPOCH, epoch_ms, original_result_error, request_relation_error, valid_release_decision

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
    reconciled_expiries: int = 0
    releases: list = field(default_factory=list)
    dispatches: list = field(default_factory=list)
    rejected_releases: list = field(default_factory=list)
    payment_conflict_rejections: list = field(default_factory=list)
    pending_releases: int = 0
    expiry_dispatches: list = field(default_factory=list)
    pending_expiry_intents: int = 0
    reconciled_expiry_intents: int = 0
    pending: int = 0
    reconciled: dict = field(default_factory=dict)

    def report(self):
        return {
            "ticket_types": len(self.stock),
            "available_by_ticket_type": self.stock,
            "reservations": sum(map(len, self.reservations.values())),
            "active_holds": sum(map(len, self.expiry.values())),
            "confirmed_requests": len(self.requests),
            "pending_requests": self.pending,
            "reconciled_requests": len(self.reconciled),
            "expired_holds": len(self.expired),
            "reconciled_expiries": self.reconciled_expiries,
            "reconciled_releases": len(self.releases),
            "pending_releases": self.pending_releases,
            "payment_conflict_rejections": len(self.payment_conflict_rejections),
            "pending_expiry_intents": self.pending_expiry_intents,
            "reconciled_expiry_intents": self.reconciled_expiry_intents,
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
        if PaymentSuccessIntent.objects.using(using).filter(
            status__in=[PaymentSuccessIntent.Status.DISPATCHING, PaymentSuccessIntent.Status.APPLIED],
        ).exists():
            raise RecoveryError("M2 consumption requires verified recovery evidence; namespace rebuild is disabled")
        if not confirm:
            return _build_plan(redis, using).report()
        return _replace_inventory(redis, using)


def _reservation_payload(row):
    return {
        "status": row.status,
        "reservation_id": str(row.pk),
        "quantity": row.quantity,
        "expires_at_ms": epoch_ms(row.expires_at),
    }


def _request_fingerprint(row):
    return {
        "ticket_type_id": str(row.ticket_type_id),
        "user_id": str(row.user_id),
        "quantity": row.quantity,
        "ttl_ms": row.ttl_ms,
    }


def _build_plan(redis, using):
    seconds, microseconds = redis.time()
    now_ms = seconds * 1000 + microseconds // 1000
    plan = RebuildPlan()
    plan.stock = dict(TicketType.objects.using(using).values_list("pk", "capacity"))
    requests = {}
    durable_reservations = {}
    for request in InventoryRequest.objects.using(using).select_related("reservation").iterator(chunk_size=BATCH_SIZE):
        request_id = str(request.pk)
        reservation = getattr(request, "reservation", None)
        issue = request_relation_error(request, reservation)
        if issue:
            raise RecoveryError(f"PostgreSQL request {request_id}: {issue}")
        requests[request_id] = request
        if reservation is not None:
            durable_reservations[str(reservation.pk)] = (reservation.ticket_type_id, _reservation_payload(reservation))

    expiry_intents = _expiry_intents(using, durable_reservations)
    intents = _release_intents(using, durable_reservations, expiry_intents)
    plan.reconciled, plan.reconciled_expiries, released, release_decisions, tagged_expiries = _check_existing_redis(
        redis, requests, durable_reservations, now_ms, plan.stock, intents, expiry_intents,
    )
    # Only PREPARED conflicts can pass the ledger and Redis evidence checks.
    plan.payment_conflict_rejections = [intent.pk for intent in intents.values() if intent.blocking_payment]
    plan.reconciled_expiry_intents = len(tagged_expiries)
    plan.pending_releases = sum(
        intent.status != OrderReleaseIntent.Status.APPLIED for intent in intents.values()
    )
    # Preview surviving receipts without crediting stock. Confirmed recovery replays from the ledger.
    plan.releases = [intents[rid] for rid in sorted(released)]
    plan.pending = sum(row.status == InventoryRequest.Status.PENDING for row in requests.values()) - len(plan.reconciled)
    for request_id, request in requests.items():
        result = plan.reconciled.get(request_id, request.result)
        if result is None:
            continue
        plan.requests[request_id] = json.dumps({**_request_fingerprint(request), "result": json.dumps(result)})
        if request_id in plan.reconciled and result["status"] == InventoryRequest.Status.HELD:
            durable_reservations[result["reservation_id"]] = (request.ticket_type_id, {
                name: result[name] for name in ("status", "reservation_id", "quantity", "expires_at_ms")
            })

    for reservation_id, (ticket, record) in durable_reservations.items():
        intent = intents.get(reservation_id)
        if intent and intent.status == OrderReleaseIntent.Status.APPLIED:
            record["operation_id"] = str(intent.pk)
        if reservation_id in release_decisions:
            record["release_decision_at_ms"] = release_decisions[reservation_id]
        expiry_intent = expiry_intents.get(reservation_id)
        deadline = record["expires_at_ms"]
        if expiry_intent and expiry_intent.status == ReservationExpiryIntent.Status.APPLIED:
            record.update(operation_id=str(expiry_intent.pk), operation_type="EXPIRE")
        if expiry_intent and expiry_intent.status == ReservationExpiryIntent.Status.DISPATCHING:
            if deadline > now_ms:
                raise RecoveryError(f"Expiry operation {expiry_intent.pk}: reservation is not due")
            plan.expiry_dispatches.append(expiry_intent)
        elif reservation_id in released:
            # A verified receipt won before expiry. Restore its debit before replaying the credit.
            record["status"] = Reservation.Status.HELD
        elif record["status"] == Reservation.Status.HELD and deadline <= now_ms:
            record["status"] = Reservation.Status.EXPIRED
            plan.expired.append(UUID(reservation_id))
        if intent and not intent.blocking_payment and intent.status != OrderReleaseIntent.Status.APPLIED:
            if record["status"] != Reservation.Status.HELD or expiry_intent:
                plan.rejected_releases.append(intent.pk)
            elif intent.status == OrderReleaseIntent.Status.DISPATCHING:
                plan.dispatches.append(intent)
        if record["status"] in (Reservation.Status.HELD, Reservation.Status.CONSUMED):
            plan.stock[ticket] -= record["quantity"]
        if record["status"] == Reservation.Status.HELD:
            plan.expiry[ticket][reservation_id] = deadline
        plan.reservations[ticket][reservation_id] = record
    plan.pending_expiry_intents = len(plan.expiry_dispatches)
    credits = defaultdict(int)
    for intent in plan.expiry_dispatches:
        credits[intent.reservation.ticket_type_id] += intent.reservation.quantity
    for intent in plan.dispatches:
        reservation = intent.order.reservation
        credits[reservation.ticket_type_id] += reservation.quantity
    for ticket, available in plan.stock.items():
        # Released stock may have been sold before the old debit was durably cleared.
        # Only the private baseline may be negative. Publication follows verified replay.
        if available + credits[ticket] < 0:
            raise RecoveryError(f"Durable and reconciled reservations exceed capacity for ticket type {ticket}")
        for reservation in plan.reservations[ticket].values():
            reservation["available"] = available
    return plan


def _release_intents(using, durable_reservations, expiry_intents):
    intents = {}
    blocking_payment = nonfailed_payment_attempts(using).filter(reservation_id=OuterRef("order__reservation_id"))
    rows = OrderReleaseIntent.objects.using(using).exclude(
        status=OrderReleaseIntent.Status.REJECTED,
    ).select_related("order__reservation").annotate(blocking_payment=Exists(blocking_payment))
    for intent in rows.iterator(chunk_size=BATCH_SIZE):
        order = intent.order
        reservation_id = str(order.reservation_id)
        if intent.blocking_payment:
            if intent.status == OrderReleaseIntent.Status.APPLIED:
                raise RecoveryError(
                    f"Release operation {intent.pk}: APPLIED release conflicts with non-failed payment attempt; "
                    "provider reconciliation required."
                )
            if intent.status == OrderReleaseIntent.Status.DISPATCHING:
                raise RecoveryError(
                    f"Release operation {intent.pk}: DISPATCHING release conflicts with a non-failed payment attempt"
                )
        if reservation_id not in durable_reservations or reservation_id in intents:
            raise RecoveryError(f"Release operation {intent.pk}: inconsistent reservation or order")
        if intent.blocking_payment:
            # PREPARED is eligible only for evidence-based rejection, even if payment moved the order on.
            intents[reservation_id] = intent
            continue
        if order.paid_at is not None:
            raise RecoveryError(f"Release operation {intent.pk}: inconsistent reservation or order")
        if intent.status == OrderReleaseIntent.Status.APPLIED:
            valid = order.status == OrderStatus.CANCELLED and order.reservation.status == Reservation.Status.RELEASED
        else:
            valid = order.status == OrderStatus.PENDING_PAYMENT
        expiry_intent = expiry_intents.get(reservation_id)
        if expiry_intent:
            valid = (
                intent.status == OrderReleaseIntent.Status.PREPARED
                and expiry_intent.status == ReservationExpiryIntent.Status.DISPATCHING
                and order.status in (OrderStatus.PENDING_PAYMENT, OrderStatus.RECONCILING)
            )
        if not valid:
            raise RecoveryError(f"Release operation {intent.pk}: inconsistent order or reservation status")
        intents[reservation_id] = intent
    return intents


def _expiry_intents(using, durable_reservations):
    intents = {}
    rows = ReservationExpiryIntent.objects.using(using).exclude(
        status=ReservationExpiryIntent.Status.REJECTED,
    ).select_related("reservation")
    for intent in rows.iterator(chunk_size=BATCH_SIZE):
        rid = str(intent.reservation_id)
        expected_status = (
            Reservation.Status.HELD if intent.status == ReservationExpiryIntent.Status.DISPATCHING
            else Reservation.Status.EXPIRED
        )
        if (
            rid not in durable_reservations or durable_reservations[rid][1]["status"] != expected_status
        ):
            raise RecoveryError(f"Expiry operation {intent.pk}: inconsistent reservation or competing intent")
        intents[rid] = intent
    return intents


def _json_object(value, context):
    try:
        record = json.loads(value)
    except (TypeError, ValueError):
        raise RecoveryError(f"{context}: invalid JSON object") from None
    if not isinstance(record, dict):
        raise RecoveryError(f"{context}: invalid JSON object")
    return record


def _matches(record, expected):
    return all(type(record.get(key)) is type(value) and record[key] == value for key, value in expected.items())


def _check_existing_redis(redis, requests, durable_reservations, now_ms, capacities, intents, expiry_intents):
    """Validate all surviving request results and per-ticket reservation indexes before replacement."""
    reconciled = {}
    expected_reservations = durable_reservations.copy()
    expected_in_redis = set()
    confirmed_due = set()
    confirmed_holds = set()
    for request_id, value in redis.hscan_iter(f"{services.PREFIX}:requests"):
        request = requests.get(request_id)
        context = f"Redis request {request_id}"
        if request is None:
            raise RecoveryError(f"{context}: unjournaled requests must be reconciled before recovery")
        envelope = _json_object(value, context)
        if not _matches(envelope, _request_fingerprint(request)):
            raise RecoveryError(f"{context}: request parameters disagree with PostgreSQL")
        result = _json_object(envelope.get("result"), context)
        issue = original_result_error(result, request.quantity)
        if issue:
            raise RecoveryError(f"{context}: {issue}")
        if request.status == InventoryRequest.Status.PENDING:
            reconciled[request_id] = result
            if result["status"] == InventoryRequest.Status.HELD:
                reservation_id = result["reservation_id"]
                if reservation_id in expected_reservations:
                    raise RecoveryError(f"{context}: reservation ID is already assigned")
                expected_reservations[reservation_id] = (request.ticket_type_id, {
                    name: result[name] for name in ("status", "reservation_id", "quantity", "expires_at_ms")
                })
        elif json.dumps(result, sort_keys=True) != json.dumps(request.result, sort_keys=True):
            raise RecoveryError(f"{context}: original result disagrees with PostgreSQL")
        if result["status"] == InventoryRequest.Status.HELD:
            reservation_id = result["reservation_id"]
            expected_in_redis.add((request.ticket_type_id, reservation_id))
            if request.status == InventoryRequest.Status.HELD:
                confirmed_holds.add(reservation_id)
                if request.reservation.status == Reservation.Status.HELD and result["expires_at_ms"] <= now_ms:
                    confirmed_due.add(reservation_id)

    observed, expired, released, release_decisions, expiry_receipts = _audit_ticket_indexes(
        redis, expected_reservations, confirmed_due, capacities, intents, confirmed_holds, expiry_intents,
    )
    tagged_expiries = {
        member for member in expiry_receipts
        if expiry_intents[member[1]].status == ReservationExpiryIntent.Status.DISPATCHING
    }
    credited = expired | tagged_expiries | {(expected_reservations[rid][0], rid) for rid in released}
    missing = expected_in_redis - observed
    if missing:
        ticket, reservation_id = min(missing)
        raise RecoveryError(f"Redis ticket {ticket}: HELD request result is missing Reservation {reservation_id}")
    payment_conflict_tickets = set()
    for rid, intent in intents.items():
        if not intent.blocking_payment:
            continue
        ticket, record = expected_reservations[rid]
        if record["status"] == Reservation.Status.RELEASED:
            raise RecoveryError(f"Release operation {intent.pk}: PREPARED release has an already released reservation")
        if rid not in confirmed_holds or (ticket, rid) not in observed:
            raise RecoveryError(
                f"Release operation {intent.pk}: missing Redis evidence for PREPARED release "
                "with a non-failed payment attempt"
            )
        payment_conflict_tickets.add(ticket)

    # An already committed expiry adds no new evidence about an interrupted operation's balance.
    ambiguous_tickets = {
        expected_reservations[rid][0] for rid, intent in expiry_intents.items()
        if intent.status == ReservationExpiryIntent.Status.DISPATCHING
        and (expected_reservations[rid][0], rid) not in tagged_expiries
    } | {
        expected_reservations[rid][0] for rid, intent in intents.items()
        if intent.status == OrderReleaseIntent.Status.DISPATCHING and rid not in released
    }
    audited_tickets = payment_conflict_tickets | {ticket for ticket, _ in credited} | (
        {ticket for ticket, _ in expiry_receipts} - ambiguous_tickets
    )
    if audited_tickets:
        # Check the live balance before applying any additional due holds in the rebuild plan.
        balances = {ticket: capacities[ticket] for ticket in audited_tickets}
        for reservation_id, (ticket, record) in expected_reservations.items():
            if ticket not in balances:
                continue
            member = (ticket, reservation_id)
            if member not in observed:
                raise RecoveryError(f"Redis ticket {ticket}: incomplete reservation evidence for terminal reconciliation")
            if member not in credited and record["status"] in (Reservation.Status.HELD, Reservation.Status.CONSUMED):
                balances[ticket] -= record["quantity"]
        for ticket, balance in balances.items():
            stock_key = services.Inventory(ticket).keys[0]
            if balance < 0 or redis.get(stock_key) != str(balance):
                raise RecoveryError(f"Redis ticket {ticket}: stock disagrees with the credited terminal state")
    return reconciled, len(expired), released, release_decisions, tagged_expiries


def _audit_ticket_indexes(
    redis, expected_reservations, confirmed_due, capacities, intents, confirmed_holds, expiry_intents,
):
    pattern = re.compile(re.escape(services.PREFIX) + r":\{ticket_type:([1-9][0-9]*)\}:(reservations|expiry)")
    ticket_ids = set()
    for suffix in ("reservations", "expiry"):
        for key in redis.scan_iter(match=f"{services.PREFIX}:*:{suffix}"):
            match = pattern.fullmatch(key)
            if match is None:
                raise RecoveryError(f"Unexpected Redis inventory index key {key}")
            ticket_ids.add(int(match[1]))

    observed = set()
    expired = set()
    released = set()
    release_decisions = {}
    tagged_expiries = set()
    for ticket in sorted(ticket_ids):
        _, reservations_key, expiry_key, _, _ = services.Inventory(ticket).keys
        expiry = dict(redis.zscan_iter(expiry_key))
        for reservation_id, value in redis.hscan_iter(reservations_key):
            context = f"Redis ticket {ticket}, Reservation {reservation_id}"
            expected = expected_reservations.get(reservation_id)
            if expected is None:
                raise RecoveryError(f"{context}: unjournaled reservation")
            expected_ticket, expected_record = expected
            if expected_ticket != ticket:
                raise RecoveryError(f"{context}: belongs to ticket {expected_ticket}")
            record = _json_object(value, context)
            if "release_decision_at_ms" in record and (
                record.get("status") != Reservation.Status.RELEASED or not record.get("operation_id")
            ):
                raise RecoveryError(f"{context}: Redis release decision evidence is incomplete or inconsistent")
            intent = intents.get(reservation_id)
            expiry_intent = expiry_intents.get(reservation_id)
            if expiry_intent and (
                record.get("status") != Reservation.Status.HELD or "operation_id" in record or "operation_type" in record
                or expiry_intent.status == ReservationExpiryIntent.Status.APPLIED
            ):
                if (
                    reservation_id not in confirmed_holds
                    or not _matches(record, {
                        **expected_record, "status": Reservation.Status.EXPIRED.value,
                        "operation_id": str(expiry_intent.pk), "operation_type": "EXPIRE",
                    })
                    or type(record.get("available")) is not int
                    or not 0 <= record["available"] <= capacities[ticket]
                    or (expiry_intent.status == ReservationExpiryIntent.Status.DISPATCHING
                        and reservation_id not in confirmed_due)
                ):
                    raise RecoveryError(f"{context}: unproven expiry receipt")
                tagged_expiries.add((ticket, reservation_id))
            elif "operation_type" in record:
                raise RecoveryError(f"{context}: unproven terminal operation type")
            elif "operation_id" in record or (intent and intent.status == OrderReleaseIntent.Status.APPLIED):
                if (
                    intent is None or reservation_id not in confirmed_holds
                    or expected_record["status"] not in (Reservation.Status.HELD, Reservation.Status.RELEASED)
                    or not _matches(record, {
                        **expected_record, "status": Reservation.Status.RELEASED.value, "operation_id": str(intent.pk),
                    })
                    or type(record.get("available")) is not int
                    or not 0 <= record["available"] <= capacities[ticket]
                ):
                    raise RecoveryError(f"{context}: unproven release receipt")
                if intent.status == OrderReleaseIntent.Status.PREPARED:
                    raise RecoveryError(f"{context}: prepared operation has a release receipt")
                if intent.status == OrderReleaseIntent.Status.DISPATCHING or "release_decision_at_ms" in record:
                    if not valid_release_decision(record, expected_record["expires_at_ms"]):
                        raise RecoveryError(
                            f"{context}: release operation {intent.pk} lacks valid release_decision_at_ms. "
                            "Manual reconciliation required."
                        )
                    release_decisions[reservation_id] = record["release_decision_at_ms"]
                if intent.status == OrderReleaseIntent.Status.DISPATCHING:
                    released.add(reservation_id)
            elif not _matches(record, expected_record):
                if (
                    reservation_id not in confirmed_due
                    or not _matches(record, {**expected_record, "status": Reservation.Status.EXPIRED.value})
                    or type(record.get("available")) is not int
                    or not 0 <= record["available"] <= capacities[ticket]
                ):
                    raise RecoveryError(f"{context}: current state or reservation data disagrees with the expected record")
                expired.add((ticket, reservation_id))
            score = expiry.pop(reservation_id, None)
            if record["status"] == Reservation.Status.HELD:
                if score is None:
                    raise RecoveryError(f"{context}: HELD reservation is missing from expiry")
                if score != record["expires_at_ms"]:
                    raise RecoveryError(f"{context}: expiry score disagrees with expires_at_ms")
            elif score is not None:
                raise RecoveryError(f"{context}: terminal reservation is present in expiry")
            observed.add((ticket, reservation_id))
        if expiry:
            reservation_id = min(expiry)
            expected = expected_reservations.get(reservation_id)
            if expected is not None and expected[0] != ticket:
                raise RecoveryError(f"Redis ticket {ticket}: expiry member {reservation_id} belongs to ticket {expected[0]}")
            raise RecoveryError(f"Redis ticket {ticket}: expiry member {reservation_id} has no Reservation in its hash")
    return observed, expired, released, release_decisions, tagged_expiries


def _persist_reconciled(plan, using):
    for request_id, result in plan.reconciled.items():
        request = InventoryRequest.objects.using(using).get(pk=request_id)
        if result["status"] == InventoryRequest.Status.HELD:
            Reservation.objects.using(using).create(
                id=UUID(result["reservation_id"]), request=request, ticket_type_id=request.ticket_type_id,
                user_id=request.user_id, quantity=request.quantity, payment_protocol=request.payment_protocol,
                expires_at=EPOCH + timedelta(milliseconds=result["expires_at_ms"]),
            )
        request.status = result["status"]
        request.result = result
        request.save(update_fields=["status", "result", "updated_at"], using=using)


def _replace_inventory(redis, using):
    control = InventoryControl.objects.using(using)
    control.update_or_create(pk=1, defaults={"writes_paused": True})
    gate = f"{services.PREFIX}:maintenance"
    # The committed PostgreSQL pause survives Redis outages and interrupted rebuilds.
    redis.set(gate, "rebuilding")
    with transaction.atomic(using=using):
        plan = _build_plan(redis, using)
        _replay_dispatches(redis, plan)
        _write_plan(redis, plan, gate)
        _verify_plan(redis, plan)
        _persist_reconciled(plan, using)
        for intent in plan.releases:
            persist_release(intent, intent.order, intent.order.reservation, using)
        Reservation.objects.using(using).filter(pk__in=plan.expired).update(status=Reservation.Status.EXPIRED)
        expire_orders(plan.expired, using)
        ReservationExpiryIntent.objects.using(using).filter(
            pk__in=[intent.pk for intent in plan.expiry_dispatches],
        ).update(status=ReservationExpiryIntent.Status.APPLIED, updated_at=timezone.now())
        OrderReleaseIntent.objects.using(using).filter(pk__in=plan.rejected_releases).update(
            status=OrderReleaseIntent.Status.REJECTED, updated_at=timezone.now(),
        )
        _mark_initialized(plan.stock, using)
    first_deadline = min((deadline for ticket in plan.expiry.values() for deadline in ticket.values()), default=0)
    # The advisory lock still excludes PostgreSQL writers. Redis opens last.
    try:
        control.filter(pk=1).update(writes_paused=False)
        opened = redis.eval(OPEN_WRITES, 1, gate, first_deadline)
        if opened == -1:
            raise RecoveryError("Redis maintenance marker disappeared during recovery")
        if opened != 1:
            raise RecoveryError("A hold expired during verification. Rerun recovery to refresh the snapshot.")
        # The exclusive advisory lock still blocks inventory writers. Terminate any remaining
        # payment-conflicting PREPARED releases only after snapshot verification and gate acknowledgement.
        OrderReleaseIntent.objects.using(using).filter(
            pk__in=plan.payment_conflict_rejections, status=OrderReleaseIntent.Status.PREPARED,
        ).update(status=OrderReleaseIntent.Status.REJECTED, updated_at=timezone.now())
    except BaseException:
        # Restore both gates where reachable. A lost Redis reply may have executed DEL.
        try:
            control.filter(pk=1).update(writes_paused=True)
        finally:
            redis.set(gate, "rebuilding")
        raise
    return plan.report()


def _replay_dispatches(redis, plan):
    """Run terminal operations on isolated copies of their PostgreSQL ledger debits."""
    verified_releases = {intent.pk for intent in plan.releases}
    plan.releases.clear()
    operations = [
        ("release", intent, intent.order.reservation) for intent in plan.dispatches
    ] + [
        ("expire", intent, intent.reservation) for intent in plan.expiry_dispatches
    ]
    for operation, intent, reservation in operations:
        ticket, rid = reservation.ticket_type_id, str(reservation.pk)
        record = plan.reservations[ticket][rid]
        expected = {
            **record, "status": "EXPIRED" if operation == "expire" else "RELEASED",
            "operation_id": str(intent.pk), "available": plan.stock[ticket] + reservation.quantity,
        }
        if operation == "expire":
            expected["operation_type"] = "EXPIRE"

        # A verified release already happened and may now be past the deadline.
        if operation != "release" or intent.pk not in verified_releases:
            _verify_dispatch_replay(redis, operation, intent, record, expected)

        plan.stock[ticket] = expected["available"]
        plan.reservations[ticket][rid] = expected
        plan.expiry[ticket].pop(rid)
        if operation == "expire":
            plan.expired.append(reservation.pk)
        else:
            plan.releases.append(intent)

    plan.reconciled_expiry_intents = len(plan.expiry_dispatches)
    plan.pending_expiry_intents = 0
    for ticket, available in plan.stock.items():
        for record in plan.reservations[ticket].values():
            record["available"] = available
    plan.pending_releases -= len(plan.releases) + len(plan.rejected_releases) + len(plan.payment_conflict_rejections)


def _verify_dispatch_replay(redis, operation, intent, record, expected):
    root = f"{services.PREFIX}-scratch:replay:{uuid4().hex}"
    keys = [f"{root}:{part}" for part in ("stock", "reservations", "expiry", "requests", "maintenance")]
    stock, reservations, expiry, _, _ = keys
    rid = record["reservation_id"]
    deadline = record["expires_at_ms"]

    # Expiry bounds scratch-key lifetime if the process is terminated.
    with redis.pipeline() as pipe:
        pipe.set(stock, expected["available"] - record["quantity"], ex=300)
        pipe.hset(reservations, rid, json.dumps(record))
        pipe.expire(reservations, 300)
        pipe.zadd(expiry, {rid: deadline})
        pipe.expire(expiry, 300)
        pipe.execute()
    try:
        receipt = json.loads(redis.eval(
            services.SCRIPT, len(keys), *keys, operation, rid, str(intent.pk), record["quantity"], deadline,
        ))
        if receipt.get("status") == "DEADLINE_PASSED":
            raise RecoveryError(f"Release operation {intent.pk}: deadline passed during replay. Rerun recovery.")
        if operation == "release":
            if not valid_release_decision(receipt, deadline):
                raise RecoveryError(f"Release operation {intent.pk}: replay lacks valid deadline evidence")
            expected["release_decision_at_ms"] = receipt["release_decision_at_ms"]
        with redis.pipeline(transaction=False) as pipe:
            pipe.get(stock)
            pipe.hget(reservations, rid)
            pipe.zscore(expiry, rid)
            count, stored, score = pipe.execute()
        stored_receipt = _json_object(stored, f"{operation} operation {intent.pk}")
        if (
            not _matches(receipt, expected) or receipt.keys() != expected.keys()
            or not _matches(stored_receipt, expected) or stored_receipt.keys() != expected.keys()
            or count != str(expected["available"]) or score is not None
        ):
            raise RecoveryError(f"{operation} operation {intent.pk}: replay verification failed")
    finally:
        redis.unlink(stock, reservations, expiry)


def _write_plan(redis, plan, gate):
    keys = sorted(set(redis.scan_iter(match=f"{services.PREFIX}:*")) - {gate})
    # Publish the verified snapshot atomically so a killed client cannot leave a partial key set.
    with redis.pipeline() as pipe:
        for offset in range(0, len(keys), BATCH_SIZE):
            pipe.unlink(*keys[offset:offset + BATCH_SIZE])
        for ticket_id, available in plan.stock.items():
            stock, reservations, expiry, _, _ = services.Inventory(ticket_id).keys
            if plan.reservations[ticket_id]:
                pipe.hset(reservations, mapping={
                    key: json.dumps(value) for key, value in plan.reservations[ticket_id].items()
                })
            if plan.expiry[ticket_id]:
                pipe.zadd(expiry, plan.expiry[ticket_id])
            pipe.set(stock, available)
        requests = list(plan.requests)
        for offset in range(0, len(requests), BATCH_SIZE):
            batch = requests[offset:offset + BATCH_SIZE]
            pipe.hset(f"{services.PREFIX}:requests", mapping={key: plan.requests[key] for key in batch})
        pipe.execute()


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
