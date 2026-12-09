import json
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import timedelta
from time import monotonic_ns
from uuid import uuid4

from django.conf import settings
from django.db import IntegrityError, InterfaceError, OperationalError, connections, transaction
from django.db.models import Exists, OuterRef, Q
from redis.exceptions import RedisError

from django.db.models.functions import Now

from inventory.coordination import InventoryPaused, inventory_operation, inventory_transaction, recovery_lock
from inventory.m2 import runtime_gate
from inventory import services as inventory
from inventory.models import InventoryControl, InventoryRequest, M2_PROTOCOL, Reservation, ReservationExpiryIntent, TicketType
from inventory.relation_checks import EPOCH, epoch_ms, request_relation_error
from orders.models import OrderReleaseIntent, OrderStatus
from orders.release_intents import _lock_order
from payments.models import (
    PaymentAttempt, PaymentAttemptStatus, PaymentCaptureConflict, PaymentCaptureObservation,
    PaymentCollectionEvidence, PaymentReceiptVerification, PaymentSuccessIntent,
)
from payments.provider_emulator import CONVERSION_VERSION, ENVIRONMENT, PAYMENT_PATTERN, PROVIDER, encode_amount


def record_capture(attempt_id, collection_id, *, using="default"):
    """T0 commits a verified emulator observation without advancing a business state."""
    with inventory_transaction(using=using, require_open=False, durable=True):
        with connections[using].cursor() as cursor:
            cursor.execute("SELECT public.payments_record_m2_capture(%s, %s)", [attempt_id, collection_id])
            return "M2_CAPTURE_RECORDED" if cursor.fetchone()[0] else "M2_CAPTURE_CONFLICT"


def _matching_observation(attempt, observation):
    account = attempt.provider_account_ref
    return (
        attempt.payment_protocol == M2_PROTOCOL and attempt.provider == PROVIDER
        and account is not None and account.provider == PROVIDER and account.environment == ENVIRONMENT
        and attempt.provider_dispatch_started_at is not None
        and attempt.provider_dispatch_currency == attempt.currency
        and attempt.provider_dispatch_amount == encode_amount(attempt.amount, attempt.currency)
        and attempt.provider_conversion_version == CONVERSION_VERSION
        and observation.provider_account_id == account.pk
        and observation.amount == attempt.amount and observation.currency == attempt.currency
        and PAYMENT_PATTERN.fullmatch(observation.provider_collection_id) is not None
        and attempt.provider_payment_id in (None, observation.provider_collection_id)
    )


def _flag_capture(observation, using):
    PaymentCaptureConflict.objects.using(using).get_or_create(
        payment_attempt_id=observation.payment_attempt_id, provider_collection_id=observation.provider_collection_id,
        defaults={"provider_account_id": observation.provider_account_id, "observed_at": Now()},
    )


def prepare(attempt_id, *, using="default"):
    """T1 recognizes the capture and creates the durable PREPARED intent."""
    observed = PaymentCaptureObservation.objects.using(using).filter(
        payment_attempt_id=attempt_id, payment_attempt__payment_protocol=M2_PROTOCOL,
    ).select_related("payment_attempt").first()
    if observed is None:
        return "not_observed"
    try:
        with inventory_transaction(using=using, require_open=False, durable=True):
            reservation, order = _lock_order(observed.payment_attempt.order_id, using)
            runtime_gate(using, reservation.request.writer_generation, role="verify")
            attempt = PaymentAttempt.objects.using(using).select_for_update(no_key=True).get(pk=attempt_id)
            if PaymentCaptureConflict.objects.using(using).filter(payment_attempt_id=attempt_id).exists():
                return "frozen"
            if PaymentSuccessIntent.objects.using(using).filter(payment_attempt_id=attempt_id).exists():
                return "prepared"
            try:
                matches = _matching_observation(attempt, observed)
            except ValueError:
                matches = False
            if not matches or attempt.status not in (
                PaymentAttemptStatus.DISPATCHING, PaymentAttemptStatus.UNKNOWN, PaymentAttemptStatus.PENDING,
            ):
                _flag_capture(observed, using)
                return "frozen"
            evidence = PaymentCollectionEvidence.objects.using(using).create(
                observation=observed, provider_account_id=observed.provider_account_id,
                provider_collection_id=observed.provider_collection_id,
            )
            PaymentSuccessIntent.objects.using(using).create(
                payment_attempt=attempt, order=order, reservation=reservation, collection_evidence=evidence,
            )
            PaymentAttempt.objects.using(using).filter(pk=attempt_id).update(
                status=PaymentAttemptStatus.SUCCEEDED, succeeded_at=Now(), updated_at=Now(),
                provider_payment_id=observed.provider_collection_id, last_provider_status="EMULATOR_CAPTURED",
                dispatch_lease_token=None, dispatch_lease_until=None, reconciliation_lease_token=None,
                reconciliation_lease_until=None, next_reconcile_at=None,
            )
            return "prepared"
    except IntegrityError as error:
        constraint = getattr(getattr(error.__cause__, "diag", None), "constraint_name", None)
        if constraint not in {"payment_m2_collection_key", "payment_attempt_one_success", "payment_attempt_account_payment_id"}:
            raise
        with inventory_transaction(using=using, require_open=False, durable=True):
            _lock_order(observed.payment_attempt.order_id, using)
            _flag_capture(observed, using)
        return "frozen"



@dataclass(frozen=True)
class LocalClockBudget:
    maximum_offset_us: int
    maximum_age_us: int


def _clock_budget():
    # An explicit isolated-test policy is required. No production thresholds or defaults.
    budget = getattr(settings, "PAYMENT_M2_LOCAL_CLOCK_BUDGET", None)
    if not isinstance(budget, LocalClockBudget) or min(budget.maximum_offset_us, budget.maximum_age_us) <= 0:
        return None
    return budget


def _epoch_us(value):
    delta = value - EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds


def _db_clock(using):
    with connections[using].cursor() as cursor:
        cursor.execute("SELECT clock_timestamp()")
        return _epoch_us(cursor.fetchone()[0])


def _sample_clock(engine, reservation, using, budget):
    for _ in range(2):
        started = monotonic_ns()
        lower_pg = _db_clock(using)
        live = engine.inspect_hold(reservation.pk)
        upper_pg = _db_clock(using)
        redis_ms = live.get("now_ms")
        age_us = (monotonic_ns() - started + 999) // 1000
        if type(redis_ms) is not int or upper_pg < lower_pg or upper_pg - lower_pg > age_us + 1:
            return None, None
        low, high = redis_ms * 1000 - upper_pg - 1, (redis_ms + 1) * 1000 - lower_pg + 1
        if (-budget.maximum_offset_us <= low <= high <= budget.maximum_offset_us
                and age_us <= budget.maximum_age_us):
            return live, (started, upper_pg, low, high, age_us)
    return None, None


def _matches(actual, expected):
    return isinstance(actual, dict) and all(
        type(actual.get(key)) is type(value) and actual[key] == value for key, value in expected.items()
    )


def _hold_identity(reservation):
    return {
        "status": "HELD", "reservation_id": str(reservation.pk), "quantity": reservation.quantity,
        "expires_at_ms": epoch_ms(reservation.expires_at), "expiry_score": epoch_ms(reservation.expires_at),
    }


def _redis():
    return inventory.redis_client(settings.INVENTORY_REDIS_URL, settings.INVENTORY_REDIS_TIMEOUT, decode_responses=True)


def _redis_origins(redis, engine, reservation):
    request = reservation.request
    original = redis.hget(engine.keys[3], str(request.pk))
    if not original or request_relation_error(request, reservation):
        return None
    try:
        envelope = json.loads(original)
        exact = (
            str(envelope["ticket_type_id"]) == str(reservation.ticket_type_id)
            and str(envelope["user_id"]) == str(reservation.user_id)
            and type(envelope["quantity"]) is int and envelope["quantity"] == reservation.quantity
            and envelope["ttl_ms"] == request.ttl_ms
            and json.loads(envelope["result"]) == request.result
        )
    except (ValueError, KeyError, TypeError):
        return None
    if not exact or redis.info("replication").get("role") != "master":
        return None
    run_id = redis.info("server").get("run_id")
    return run_id if isinstance(run_id, str) and re.fullmatch(r"[0-9a-f]{40}", run_id) else None


def _locked_intent(intent_id, using):
    first = PaymentSuccessIntent.objects.using(using).only("order_id", "payment_attempt_id").get(pk=intent_id)
    reservation, order = _lock_order(first.order_id, using)
    attempt = PaymentAttempt.objects.using(using).select_for_update(no_key=True).get(pk=first.payment_attempt_id)
    intent = PaymentSuccessIntent.objects.using(using).select_for_update(no_key=True).get(pk=intent_id)
    return reservation, order, attempt, intent


def _freeze(intent, reason, using):
    PaymentSuccessIntent.objects.using(using).filter(pk=intent.pk, freeze_reason="").update(freeze_reason=reason)
    return "frozen"


def _authorize_locked(intent_id, using):
    with transaction.atomic(using=using, durable=True):
        reservation, order, attempt, intent = _locked_intent(intent_id, using)
        gate = runtime_gate(using, reservation.request.writer_generation, role="verify", check_redis=True)
        if intent.freeze_reason:
            return "frozen"
        if intent.status != PaymentSuccessIntent.Status.PREPARED:
            return intent.status
        if PaymentCaptureConflict.objects.using(using).filter(payment_attempt_id=attempt.pk).exists():
            return _freeze(intent, "capture_conflict", using)
        if reservation.status in (Reservation.Status.EXPIRED, Reservation.Status.RELEASED):
            intent.status = PaymentSuccessIntent.Status.COMPENSATION_REQUIRED
            intent.save(update_fields=["status"], using=using)
            return intent.status
        if (order.status != OrderStatus.PENDING_PAYMENT or order.paid_at is not None
                or reservation.status != Reservation.Status.HELD or attempt.status != PaymentAttemptStatus.SUCCEEDED):
            return _freeze(intent, "not_original_payable_hold", using)
        if (OrderReleaseIntent.objects.using(using).filter(order__reservation=reservation, status__in=(
                OrderReleaseIntent.Status.DISPATCHING, OrderReleaseIntent.Status.APPLIED,
            )).exists() or ReservationExpiryIntent.objects.using(using).filter(reservation=reservation).exclude(
                status=ReservationExpiryIntent.Status.REJECTED,
            ).exists()):
            return "competing_intent"

        budget = _clock_budget()
        if budget is None:
            return "clock_unavailable"
        engine = inventory.Inventory(reservation.ticket_type_id)
        with _redis() as redis:
            run_id = _redis_origins(redis, engine, reservation)
        if run_id is None:
            return _freeze(intent, "hold_provenance_mismatch", using)
        live, timing = _sample_clock(engine, reservation, using, budget)
        if timing is None:
            return "clock_unavailable"
        if not _matches(live, _hold_identity(reservation)) or live.get("consume_guard_operation_id") is not None:
            return _freeze(intent, "hold_evidence_mismatch", using)
        started, pg_us, offset_lower, offset_upper, first_age_us = timing
        with _redis() as redis:
            if redis.info("server").get("run_id") != run_id:
                return _freeze(intent, "inventory_incarnation_unknown", using)
        if (monotonic_ns() - started + 999) // 1000 > budget.maximum_age_us:
            return "clock_unavailable"
        cutoff = min(order.expires_at, reservation.expires_at)
        if live["now_ms"] >= epoch_ms(cutoff) or pg_us >= _epoch_us(cutoff):
            intent.status = PaymentSuccessIntent.Status.COMPENSATION_REQUIRED
            intent.save(update_fields=["status"], using=using)
            return intent.status

        intent.operation_id = uuid4()
        intent.status = PaymentSuccessIntent.Status.DISPATCHING
        intent.authorization = {
            "reservation_id": str(reservation.pk), "request_id": str(reservation.request_id),
            "quantity": reservation.quantity, "expires_at_ms": epoch_ms(reservation.expires_at),
            "order_deadline_us": str(_epoch_us(order.expires_at)), "redis_sample_ms": live["now_ms"],
            "pg_sample_us": str(pg_us), "write_not_after_us": str(pg_us + budget.maximum_age_us - first_age_us),
            "offset_lower_us": offset_lower, "offset_upper_us": offset_upper,
            "generation": str(gate.generation), "namespace": inventory.PREFIX, "redis_run_id": run_id,
        }
        try:
            intent.save(update_fields=["status", "operation_id", "authorization"], using=using)
        except IntegrityError as error:
            if getattr(getattr(error.__cause__, "diag", None), "constraint_name", None) != "payment_m2_clock_window":
                raise
            return "clock_unavailable"
    return "authorized"


def authorize(intent_id, *, using="default"):
    with inventory_operation(using=using):
        return _authorize_locked(intent_id, using)



def _receipt_matches(live, receipt, intent, reservation):
    return (
        _matches(live, {
            "status": "CONSUMED", "reservation_id": str(reservation.pk),
            "quantity": reservation.quantity, "expires_at_ms": epoch_ms(reservation.expires_at),
            "operation_id": str(intent.operation_id), "consume_guard_operation_id": str(intent.operation_id),
            "operation_type": "CONSUME",
        })
        and "expiry_score" not in live and live.get("consume_receipt") == receipt
        and _matches(receipt, {
            "status": "CONSUMED", "reservation_id": str(reservation.pk), "operation_id": str(intent.operation_id),
            "operation_type": "CONSUME", "source": "REDIS_EXECUTION", "authorization": intent.authorization,
        })
        and type(receipt.get("executed_at_ms")) is int
        and receipt["executed_at_ms"] >= intent.authorization["redis_sample_ms"]
    )


def _apply_online(intent_id, receipt, using):
    with connections[using].cursor() as cursor:
        cursor.execute("SELECT public.payments_apply_m2_online(%s, %s::jsonb)", [intent_id, json.dumps(receipt)])
        return cursor.fetchone()[0]


def _consume_and_apply(intent_id, using, *, first=False):
    with transaction.atomic(using=using, durable=True):
        reservation, order, attempt, intent = _locked_intent(intent_id, using)
        if intent.status != PaymentSuccessIntent.Status.DISPATCHING or intent.freeze_reason:
            return "frozen" if intent.freeze_reason else intent.status
        runtime_gate(using, reservation.request.writer_generation, role="verify", check_redis=True)
        if (order.status != OrderStatus.PENDING_PAYMENT or reservation.status != Reservation.Status.HELD
                or attempt.status != PaymentAttemptStatus.SUCCEEDED
                or PaymentCaptureConflict.objects.using(using).filter(payment_attempt_id=attempt.pk).exists()):
            return _freeze(intent, "ledger_conflict", using)
        engine = inventory.Inventory(reservation.ticket_type_id)
        with _redis() as redis:
            if _redis_origins(redis, engine, reservation) != intent.authorization["redis_run_id"]:
                return _freeze(intent, "inventory_incarnation_unknown", using)
        receipt = engine.consume(reservation.pk, intent.operation_id, intent.authorization, first=first)
        if receipt["status"] == "CONSUME_GUARD_MISSING":
            return "guard_recovery_required"
        if receipt["status"] != "CONSUMED" or not _receipt_matches(
            engine.inspect_hold(reservation.pk), receipt, intent, reservation,
        ):
            return _freeze(intent, "receipt_conflict", using)
        if not _apply_online(intent.pk, receipt, using):
            return _freeze(intent, "confirmation_conflict", using)
    committed = PaymentSuccessIntent.objects.using(using).filter(
        pk=intent_id, status=PaymentSuccessIntent.Status.APPLIED, applied_receipt__isnull=False,
    ).exists()
    return PaymentSuccessIntent.Status.APPLIED if committed else "confirmation_unverified"


def _clear_guard(intent_id, using):
    with transaction.atomic(using=using, durable=True):
        reservation, order, attempt, intent = _locked_intent(intent_id, using)
        if intent.status != PaymentSuccessIntent.Status.APPLIED or intent.freeze_reason or intent.guard_cleared_at:
            return "unchanged"
        runtime_gate(using, reservation.request.writer_generation, role="verify", check_redis=True)
        if (intent.applied_receipt_id != intent.operation_id or order.status != OrderStatus.PAID
                or reservation.status != Reservation.Status.CONSUMED or attempt.status != PaymentAttemptStatus.SUCCEEDED):
            return _freeze(intent, "applied_ledger_conflict", using)
        verified = PaymentReceiptVerification.objects.using(using).get(pk=intent.operation_id)
        engine = inventory.Inventory(reservation.ticket_type_id)
        with _redis() as redis:
            if redis.info("server").get("run_id") != intent.authorization["redis_run_id"]:
                return _freeze(intent, "inventory_incarnation_unknown", using)
        live = engine.inspect_hold(reservation.pk)
        # A lost clear reply is safe when the original receipt is still intact.
        if live.get("consume_guard_operation_id") is None:
            live = {**live, "consume_guard_operation_id": str(intent.operation_id)}
        if not _receipt_matches(live, verified.payload, intent, reservation):
            return _freeze(intent, "applied_receipt_conflict", using)
        reply = engine.clear_consume_guard(reservation.pk, intent.operation_id, intent.authorization)
        if reply.get("status") != "CONSUME_GUARD_CLEARED":
            return _freeze(intent, "guard_conflict", using)
        PaymentSuccessIntent.objects.using(using).filter(pk=intent.pk).update(guard_cleared_at=Now())
        return "guard_cleared"


def coordinate(intent_id, *, using="default"):
    with inventory_operation(using=using):
        state = _authorize_locked(intent_id, using)
        if state in ("authorized", PaymentSuccessIntent.Status.DISPATCHING):
            state = _consume_and_apply(intent_id, using, first=state == "authorized")
        if state == PaymentSuccessIntent.Status.APPLIED:
            _clear_guard(intent_id, using)
        return state



def _prove_existing_namespace(redis, current, using):
    """Prove a live, unchanged inventory projection before restoring only its missing guard."""
    if (redis.info("replication").get("role") != "master"
            or redis.info("server").get("run_id") != current.authorization["redis_run_id"]
            or inventory.PREFIX != current.authorization["namespace"]):
        return False
    if (InventoryRequest.objects.using(using).filter(status=InventoryRequest.Status.PENDING).exists()
            or OrderReleaseIntent.objects.using(using).filter(status=OrderReleaseIntent.Status.DISPATCHING).exists()
            or ReservationExpiryIntent.objects.using(using).filter(status=ReservationExpiryIntent.Status.DISPATCHING).exists()):
        return False

    reservations = defaultdict(list)
    for row in Reservation.objects.using(using).select_related("request").iterator(chunk_size=100):
        reservations[row.ticket_type_id].append(row)
    intents = {
        i.reservation_id: i for i in PaymentSuccessIntent.objects.using(using).exclude(
            operation_id__isnull=True,
        ).select_related("applied_receipt")
    }
    expected_keys = {f"{inventory.PREFIX}:maintenance"}
    expected_requests = set()
    for req in InventoryRequest.objects.using(using).iterator(chunk_size=100):
        raw = redis.hget(f"{inventory.PREFIX}:requests", str(req.pk))
        if raw is None:
            return False
        envelope = json.loads(raw)
        if (envelope.get("quantity") != req.quantity or envelope.get("ttl_ms") != req.ttl_ms
                or str(envelope.get("ticket_type_id")) != str(req.ticket_type_id)
                or str(envelope.get("user_id")) != str(req.user_id) or json.loads(envelope["result"]) != req.result):
            return False
        expected_requests.add(str(req.pk))
    if expected_requests:
        key = f"{inventory.PREFIX}:requests"
        expected_keys.add(key)
        if redis.hlen(key) != len(expected_requests):
            return False

    for ticket_id, capacity in TicketType.objects.using(using).values_list("pk", "capacity"):
        stock, hashes, expiry, _, _ = inventory.Inventory(ticket_id).keys
        rows = reservations[ticket_id]
        held_index = {}
        if redis.hlen(hashes) != len(rows):
            return False
        expected_keys.add(stock)
        if rows:
            expected_keys.add(hashes)
        debit = 0
        for row in rows:
            rid = str(row.pk)
            raw = redis.hget(hashes, rid)
            live = json.loads(raw) if raw else None
            if request_relation_error(row.request, row) or not _matches(live, {
                "status": row.status, "reservation_id": rid, "quantity": row.quantity,
                "expires_at_ms": epoch_ms(row.expires_at),
            }):
                return False
            guard = live.get("consume_guard_operation_id")
            matched = intents.get(row.pk)
            if row.status in (Reservation.Status.HELD, Reservation.Status.CONSUMED):
                debit += row.quantity
            if row.status == Reservation.Status.HELD:
                if live.get("operation_id") or live.get("operation_type") or "consume_receipt" in live:
                    return False
                if guard is not None and (matched is None or guard != str(matched.operation_id)):
                    return False
                held_index[rid] = epoch_ms(row.expires_at)
            elif matched is not None:
                if (matched.status != PaymentSuccessIntent.Status.APPLIED or matched.applied_receipt is None
                        or (guard is not None and guard != str(matched.operation_id))
                        or live.get("consume_receipt") != matched.applied_receipt.payload
                        or live.get("operation_id") != str(matched.operation_id)
                        or live.get("operation_type") != "CONSUME"):
                    return False
            elif guard is not None or live.get("operation_type") == "CONSUME" or "consume_receipt" in live:
                return False
        if held_index:
            expected_keys.add(expiry)
        if dict(redis.zrange(expiry, 0, -1, withscores=True)) != held_index or redis.get(stock) != str(capacity-debit):
            return False
    return set(redis.scan_iter(match=f"{inventory.PREFIX}:*")) == expected_keys


def repair_guard(intent_id, *, using="default"):
    # This is an intact-namespace repair. It never replaces inventory or rebuilds evidence.
    with recovery_lock(using=using), _redis() as redis:
        intent = PaymentSuccessIntent.objects.using(using).select_related("reservation__request").get(pk=intent_id)
        if intent.status != PaymentSuccessIntent.Status.DISPATCHING or intent.freeze_reason:
            return not intent.freeze_reason and intent.status == PaymentSuccessIntent.Status.APPLIED
        runtime_gate(using, intent.reservation.request.writer_generation, role="verify", check_redis=True)
        engine = inventory.Inventory(intent.reservation.ticket_type_id)
        gate = engine.keys[4]
        control = InventoryControl.objects.using(using)
        if control.filter(pk=1, writes_paused=True).exists() or redis.exists(gate):
            return False
        if redis.info("server").get("run_id") != intent.authorization["redis_run_id"]:
            _freeze(intent, "inventory_incarnation_unknown", using)
            return False
        marker = f"m2-guard:{intent.operation_id}"
        control.update_or_create(pk=1, defaults={"writes_paused": True})
        if not redis.set(gate, marker, nx=True):
            raise inventory.InventoryUnavailable("Redis maintenance gate could not be acquired")
        try:
            proven = _prove_existing_namespace(redis, intent, using)
        except (ValueError, TypeError, KeyError):
            proven = False
        if proven:
            response = engine.repair_consume_guard(intent.reservation_id, intent.operation_id, intent.authorization)
            if response.get("status") != "CONSUME_GUARD_REPAIRED":
                _freeze(intent, "guard_repair_evidence", using)
                proven = False
        else:
            _freeze(intent, "namespace_proof_missing", using)
        # All writes still excluded by the independent recovery lock. Redis opens last.
        if redis.get(gate) != marker:
            raise inventory.InventoryUnavailable("Redis maintenance gate changed during repair")
        control.filter(pk=1).update(writes_paused=False)
        try:
            if redis.delete(gate) != 1:
                raise inventory.InventoryUnavailable("Redis maintenance gate was not released")
        except (RedisError, inventory.InventoryUnavailable):
            control.filter(pk=1).update(writes_paused=True)
            raise
        return proven


def scan(*, using="default", limit=20):
    runtime_gate(using, role="verify")
    intents = PaymentSuccessIntent.objects.using(using)
    observations = PaymentCaptureObservation.objects.using(using).filter(
        payment_attempt__payment_protocol=M2_PROTOCOL,
    ).filter(
        ~Exists(intents.filter(payment_attempt_id=OuterRef("payment_attempt_id"))),
        ~Exists(PaymentCaptureConflict.objects.using(using).filter(payment_attempt_id=OuterRef("payment_attempt_id"))),
    )
    totals = {"prepared": 0, "applied": 0, "deferred": 0, "frozen": 0}
    for attempt_id in observations.order_by("observed_at", "pk").values_list("payment_attempt_id", flat=True)[:limit]:
        try:
            outcome = prepare(attempt_id, using=using)
            totals[outcome if outcome in ("prepared", "frozen") else "deferred"] += 1
        except (OperationalError, InterfaceError):
            connections[using].close()
            totals["deferred"] += 1
    eligible = intents.filter(freeze_reason="", next_action_at__lte=Now()).filter(
        Q(status__in=[PaymentSuccessIntent.Status.PREPARED, PaymentSuccessIntent.Status.DISPATCHING])
        | Q(status=PaymentSuccessIntent.Status.APPLIED, guard_cleared_at__isnull=True),
    )
    for intent_id in eligible.order_by("next_action_at", "id").values_list("pk", flat=True)[:limit]:
        try:
            outcome = coordinate(intent_id, using=using)
            if outcome == "guard_recovery_required" and repair_guard(intent_id, using=using):
                outcome = coordinate(intent_id, using=using)
        except (InventoryPaused, inventory.InventoryUnavailable, RedisError):
            outcome = "deferred"
        except (OperationalError, InterfaceError):
            connections[using].close()
            outcome = "deferred"
        if outcome == PaymentSuccessIntent.Status.APPLIED:
            totals["applied"] += 1
        elif outcome == "frozen":
            totals["frozen"] += 1
        else:
            totals["deferred"] += 1
            intents.filter(pk=intent_id, freeze_reason="", next_action_at__lte=Now()).update(
                next_action_at=Now() + timedelta(seconds=15),
            )
    return totals
