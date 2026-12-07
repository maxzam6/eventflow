import json
from collections import Counter
from enum import StrEnum
from math import isfinite
from uuid import UUID

from django.conf import settings
from django.db import connections, transaction
from django.db.models import Count, Exists, OuterRef, Prefetch
from django.utils import timezone
from redis.exceptions import RedisError, ResponseError

from inventory import services
from inventory.coordination import recovery_lock
from inventory.models import InventoryControl, InventoryRequest, Reservation, ReservationExpiryIntent
from inventory.relation_checks import epoch_ms, valid_release_decision
from orders.models import OrderReleaseIntent
from payments.models import PaymentAttempt, PaymentAttemptStatus, nonfailed_payment_attempts


class RedisEvidence(StrEnum):
    NO_REDIS_RECORD = "NO_REDIS_RECORD"
    HELD_WITHOUT_RELEASE_RECEIPT = "HELD_WITHOUT_RELEASE_RECEIPT"
    MATCHING_RELEASE_RECEIPT = "MATCHING_RELEASE_RECEIPT"
    RELEASE_RECEIPT_OTHER_OPERATION = "RELEASE_RECEIPT_OTHER_OPERATION"
    INCOMPLETE_RELEASE_EVIDENCE = "INCOMPLETE_RELEASE_EVIDENCE"
    EXPIRE_RECEIPT = "EXPIRE_RECEIPT"
    MALFORMED_REDIS_RECORD = "MALFORMED_REDIS_RECORD"
    REDIS_UNAVAILABLE = "REDIS_UNAVAILABLE"
    UNKNOWN = "UNKNOWN"


CONFLICT_STATUSES = (
    OrderReleaseIntent.Status.PREPARED, OrderReleaseIntent.Status.DISPATCHING, OrderReleaseIntent.Status.APPLIED,
)


def _status_counts(rows, statuses):
    counts = dict(rows.values("status").annotate(total=Count("pk")).order_by().values_list("status", "total"))
    return {status: counts.get(status, 0) for status in statuses}


def _conflicting_intents(using):
    blocking = nonfailed_payment_attempts(using).filter(reservation_id=OuterRef("order__reservation_id"))
    attempts = PaymentAttempt.objects.using(using).only(
        "id", "reservation_id", "order_id", "attempt_number", "status", "provider", "created_at", "updated_at",
    ).order_by("created_at", "pk")
    return (
        OrderReleaseIntent.objects.using(using)
        .filter(Exists(blocking), status__in=CONFLICT_STATUSES)
        .select_related("order__reservation__expiry_intent")
        .only(
            "operation_id", "status", "order__status", "order__reservation__status",
            "order__reservation__ticket_type_id", "order__reservation__request_id",
            "order__reservation__quantity", "order__reservation__expires_at",
            "order__reservation__expiry_intent__status",
        )
        .prefetch_related(Prefetch("order__reservation__payment_attempts", queryset=attempts, to_attr="audit_attempts"))
        .order_by("pk")
        .iterator(chunk_size=200)
    )


def _json_object(raw):
    if not isinstance(raw, (bytes, str)):
        return None
    try:
        parsed = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _operation_id(value):
    if isinstance(value, str) and len(value) == 36:
        try:
            if str(UUID(value)) == value:
                return value
        except ValueError:
            pass
    return None


def _classify_record(raw, record, intent, reservation, expiry_intent, score):
    if raw is None:
        return RedisEvidence.NO_REDIS_RECORD, None
    if record is None:
        return RedisEvidence.MALFORMED_REDIS_RECORD, "invalid_reservation_json"

    status = record.get("status")
    operation_id = _operation_id(record.get("operation_id"))
    deadline = epoch_ms(reservation.expires_at)
    if "release_decision_at_ms" in record and (
        status != Reservation.Status.RELEASED or not operation_id or "operation_type" in record
    ):
        return RedisEvidence.INCOMPLETE_RELEASE_EVIDENCE, "contradictory_release_decision"

    if status not in Reservation.Status.values or (
        record.get("reservation_id") != str(reservation.pk)
        or type(record.get("quantity")) is not int or record["quantity"] != reservation.quantity
        or type(record.get("expires_at_ms")) is not int or record["expires_at_ms"] != deadline
    ):
        return RedisEvidence.MALFORMED_REDIS_RECORD, "reservation_identity_or_deadline_mismatch"

    if status == Reservation.Status.RELEASED:
        if not operation_id or "operation_type" in record or not valid_release_decision(record, deadline):
            return RedisEvidence.INCOMPLETE_RELEASE_EVIDENCE, "missing_or_invalid_release_decision"
        if operation_id != str(intent.pk):
            return RedisEvidence.RELEASE_RECEIPT_OTHER_OPERATION, "incomplete_release_evidence_for_intent"
        if score is not None:
            return RedisEvidence.INCOMPLETE_RELEASE_EVIDENCE, "released_reservation_in_expiry_index"
        return RedisEvidence.MATCHING_RELEASE_RECEIPT, None

    if status == Reservation.Status.HELD and "operation_id" not in record and "operation_type" not in record:
        return RedisEvidence.HELD_WITHOUT_RELEASE_RECEIPT, None
    if (
        status == Reservation.Status.EXPIRED and record.get("operation_type") == "EXPIRE" and score is None
        and expiry_intent is not None and expiry_intent.status != ReservationExpiryIntent.Status.REJECTED
        and operation_id == str(expiry_intent.pk)
    ):
        return RedisEvidence.EXPIRE_RECEIPT, None
    return RedisEvidence.UNKNOWN, None


def _maintenance_state(redis):
    try:
        value = redis.get(f"{services.PREFIX}:maintenance")
    except ResponseError:
        return "UNKNOWN"
    except RedisError:
        return RedisEvidence.REDIS_UNAVAILABLE
    return None if value is None else "rebuilding" if value == b"rebuilding" else "UNKNOWN"


def _redis_values(redis, reservation):
    stock, reservations, expiry, requests, _ = services.Inventory(reservation.ticket_type_id).keys
    rid = str(reservation.pk)
    with redis.pipeline(transaction=False) as pipe:
        pipe.get(stock)
        pipe.hget(reservations, rid)
        pipe.zscore(expiry, rid)
        pipe.hget(requests, str(reservation.request_id))
        return pipe.execute(raise_on_error=False)


def _redis_evidence(values, maintenance, intent, reservation, expiry_intent):
    evidence = {
        "classification": RedisEvidence.REDIS_UNAVAILABLE,
        "reservation_record_exists": None,
        "redis_reservation_status": None,
        "redis_operation_id": None,
        "redis_operation_type": None,
        "has_release_decision_at_ms": None,
        "release_decision_at_ms": None,
        "expiry_index_member": None,
        "expiry_index_score": None,
        "stock_value": None,
        "original_request_exists": None,
        "original_request_result_status": None,
        "maintenance_state": maintenance,
        "issues": [],
    }
    if values is None:
        return {**evidence, "maintenance_state": RedisEvidence.REDIS_UNAVAILABLE}

    stock, raw, score, request_raw = values
    parsed = _json_object(raw)
    record = parsed if parsed is not None else {}
    request = _json_object(request_raw) or {}
    original_result = _json_object(request.get("result")) or {}

    classification, issue = _classify_record(raw, parsed, intent, reservation, expiry_intent, score)
    issues = [issue] if issue else []
    issues.extend(
        name for name, value in zip(
            ("stock_read_error", "reservation_read_error", "expiry_index_read_error", "request_read_error"),
            values, strict=True,
        )
        if isinstance(value, RedisError)
    )
    status = record.get("status")
    kind = record.get("operation_type")
    request_status = original_result.get("status")
    timestamp = record.get("release_decision_at_ms")
    stock_value = None
    if isinstance(stock, bytes) and len(stock) <= 20:
        try:
            stock_value = int(stock)
        except ValueError:
            pass

    return {
        **evidence,
        "classification": classification,
        "reservation_record_exists": None if isinstance(raw, RedisError) else raw is not None,
        "redis_reservation_status": status if status in Reservation.Status.values else None,
        "redis_operation_id": _operation_id(record.get("operation_id")),
        "redis_operation_type": kind if kind in ("EXPIRE", "RELEASE") else None,
        "has_release_decision_at_ms": "release_decision_at_ms" in record if parsed is not None else None,
        "release_decision_at_ms": timestamp if type(timestamp) is int else None,
        "expiry_index_member": None if isinstance(score, RedisError) else score is not None,
        "expiry_index_score": score if isinstance(score, float) and isfinite(score) else None,
        "stock_value": stock_value,
        "original_request_exists": None if isinstance(request_raw, RedisError) else request_raw is not None,
        "original_request_result_status": request_status if request_status in InventoryRequest.Status.values else None,
        "issues": issues,
    }


def _conflict_record(intent, reservation, expiry_intent, evidence):
    critical = intent.status == OrderReleaseIntent.Status.APPLIED or (
        intent.status == OrderReleaseIntent.Status.PREPARED
        and evidence["redis_reservation_status"] == Reservation.Status.RELEASED
    )
    return {
        "release_intent_id": intent.pk,
        "release_intent_status": intent.status,
        "order_id": intent.order_id,
        "order_status": intent.order.status,
        "reservation_id": reservation.pk,
        "reservation_status": reservation.status,
        "reservation_ticket_type_id": reservation.ticket_type_id,
        "reservation_quantity": reservation.quantity,
        "reservation_expires_at": reservation.expires_at,
        "expiry_intent_id": expiry_intent.pk if expiry_intent else None,
        "expiry_intent_status": expiry_intent.status if expiry_intent else None,
        "severity": "CRITICAL" if critical else "HIGH",
        "payment_attempts": [
            {
                "payment_attempt_id": attempt.pk,
                "attempt_number": attempt.attempt_number,
                "order_id": attempt.order_id,
                "status": attempt.status,
                "provider": attempt.provider,
                "created_at": attempt.created_at,
                "updated_at": attempt.updated_at,
                "is_non_failed": attempt.status != PaymentAttemptStatus.FAILED,
            }
            for attempt in reservation.audit_attempts
        ],
        "redis_evidence": evidence,
    }


def audit_payment_release_conflicts(*, using="default"):
    """Read one PostgreSQL snapshot, together with Redis evidence under the shared inventory protocol."""
    with recovery_lock(using=using), transaction.atomic(using=using, durable=True):
        with connections[using].cursor() as cursor:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        report = {
            "audit_timestamp": timezone.now(),
            "database_alias": using,
            "postgres_writes_paused": InventoryControl.objects.using(using).filter(pk=1, writes_paused=True).exists(),
            "redis_maintenance_state": None,
            "total_release_intents_by_status": _status_counts(OrderReleaseIntent.objects.using(using), OrderReleaseIntent.Status.values),
            "total_payment_attempts_by_status": _status_counts(PaymentAttempt.objects.using(using), PaymentAttemptStatus.values),
        }
        conflicts = []
        with services.redis_client(settings.INVENTORY_REDIS_URL, settings.INVENTORY_REDIS_TIMEOUT) as redis:
            maintenance = _maintenance_state(redis)
            redis_available = maintenance != RedisEvidence.REDIS_UNAVAILABLE
            report["redis_maintenance_state"] = maintenance
            for intent in _conflicting_intents(using):
                reservation = intent.order.reservation
                expiry_intent = getattr(reservation, "expiry_intent", None)
                values = None
                if redis_available:
                    try:
                        values = _redis_values(redis, reservation)
                    except RedisError:
                        redis_available = False
                evidence = _redis_evidence(values, maintenance, intent, reservation, expiry_intent)
                conflicts.append(_conflict_record(intent, reservation, expiry_intent, evidence))

        by_release = Counter(row["release_intent_status"] for row in conflicts)
        by_evidence = Counter(row["redis_evidence"]["classification"] for row in conflicts)
        report.update(
            total_conflicts=len(conflicts),
            conflicts_by_release_status={status: by_release[status] for status in CONFLICT_STATUSES},
            conflicts_by_redis_evidence_classification={kind: by_evidence[kind] for kind in RedisEvidence},
            conflicts=conflicts,
        )
        return report
