import json
from concurrent.futures import ThreadPoolExecutor
from io import StringIO
from threading import Event
from uuid import uuid4

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from django.db import connection, connections
from redis import Redis
from redis.client import Pipeline

from inventory.coordination import inventory_transaction, recovery_lock
from inventory.models import InventoryControl, InventoryInitialization, InventoryRequest
from inventory.reservation_service import expire_reservation
from inventory.services import Inventory
from orders.release_intents import persist_release
from payments import conflict_audit
from payments.models import PaymentAttempt
from test_historical_payment_recovery import _ledger, _legacy_intent, _release_receipt
from test_inventory import disable_broker_publish, inventory_redis_snapshot, redis_db
from test_payment_attempts import _create_order, order
from test_payment_lifecycle import _advance, _pay, _replace, _revision
from test_release_intents import make_due


pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def audit(redis_db, monkeypatch):
    redis_command = Redis.execute_command
    pipeline_execute = Pipeline.execute
    query_conflicts = conflict_audit._conflicting_intents
    read_commands = {"GET", "HGET", "ZSCORE"}

    def readonly_command(client, command, *args, **kwargs):
        assert command in read_commands
        return redis_command(client, command, *args, **kwargs)

    def readonly_pipeline(pipe, *args, **kwargs):
        assert pipe.transaction is False
        assert all(command[0] in read_commands for command, _ in pipe.command_stack)
        return pipeline_execute(pipe, *args, **kwargs)

    def readonly_query(execute, sql, params, many, context):
        assert sql.startswith(("SELECT ", "SET TRANSACTION ", "SHOW "))
        return execute(sql, params, many, context)

    def verify_readonly_transaction(using):
        with connections[using].cursor() as cursor:
            cursor.execute("SHOW transaction_read_only")
            assert cursor.fetchone() == ("on",)
            cursor.execute("SHOW transaction_isolation")
            assert cursor.fetchone() == ("repeatable read",)
        return query_conflicts(using)

    def snapshot():
        return (
            _ledger(),
            [
                list(model.objects.order_by("pk").values())
                for model in (InventoryControl, InventoryRequest, InventoryInitialization)
            ],
            inventory_redis_snapshot(redis_db),
            redis_db.get(f"{conflict_audit.services.PREFIX}:maintenance"),
        )

    def run(*, alias="default"):
        before = snapshot()
        output = StringIO()
        try:
            with monkeypatch.context() as patch, connection.execute_wrapper(readonly_query):
                patch.setattr(Redis, "execute_command", readonly_command)
                patch.setattr(Pipeline, "execute", readonly_pipeline)
                patch.setattr(conflict_audit, "_conflicting_intents", verify_readonly_transaction)
                call_command("audit_payment_release_conflicts", database=alias, stdout=output)
            return json.loads(output.getvalue())
        finally:
            assert snapshot() == before

    return run


def _only_conflict(report, classification):
    assert report["total_conflicts"] == 1
    assert report["conflicts_by_redis_evidence_classification"][classification] == 1
    conflict, = report["conflicts"]
    evidence = conflict["redis_evidence"]
    assert evidence["classification"] == classification
    return conflict, evidence


def _corrupt_record(redis, engine, order, **fields):
    key = engine.keys[1]
    rid = str(order.reservation_id)
    record = json.loads(redis.hget(key, rid))
    redis.hset(key, rid, json.dumps({**record, **fields}))


def test_zero_conflict_report_includes_existing_maintenance_state(order, redis_db, audit):
    # Rejected intents are counted in the summary and excluded from conflicts.
    _pay(order)
    _legacy_intent(order, "REJECTED")
    engine = Inventory(order.reservation.ticket_type_id)
    InventoryControl.objects.update_or_create(pk=1, defaults={"writes_paused": True})
    redis_db.set(engine.keys[4], "rebuilding")

    report = audit()
    assert report["audit_timestamp"]
    assert report["database_alias"] == "default"
    assert report["postgres_writes_paused"] is True and report["redis_maintenance_state"] == "rebuilding"
    assert report["total_release_intents_by_status"] == {"PREPARED": 0, "DISPATCHING": 0, "APPLIED": 0, "REJECTED": 1}
    assert report["total_payment_attempts_by_status"] == {
        "DISPATCHING": 1, "PENDING": 0, "UNKNOWN": 0, "SUCCEEDED": 0, "FAILED": 0,
    }
    assert report["total_conflicts"] == 0 and report["conflicts"] == []
    assert not any(report["conflicts_by_release_status"].values())
    assert not any(report["conflicts_by_redis_evidence_classification"].values())
    with recovery_lock():
        pass


@pytest.mark.parametrize("payment_status", ["UNKNOWN", "SUCCEEDED"])
def test_prepared_conflict_lists_payment_and_held_redis_evidence(order, audit, payment_status):
    attempt = _pay(order)
    _advance(attempt, payment_status)
    PaymentAttempt.objects.filter(pk=attempt.pk).update(provider_payment_id="private-provider-reference")
    intent = _legacy_intent(order, "PREPARED")

    report = audit()
    conflict, evidence = _only_conflict(report, "HELD_WITHOUT_RELEASE_RECEIPT")
    assert report["postgres_writes_paused"] is False and report["redis_maintenance_state"] is None
    assert report["conflicts_by_release_status"]["PREPARED"] == 1
    assert conflict["release_intent_id"] == str(intent.pk)
    assert conflict["order_id"] == str(order.pk) and conflict["order_status"] == "PENDING_PAYMENT"
    assert conflict["reservation_id"] == str(order.reservation_id) and conflict["reservation_status"] == "HELD"
    assert conflict["reservation_ticket_type_id"] == order.reservation.ticket_type_id
    assert conflict["reservation_quantity"] == order.reservation.quantity and conflict["reservation_expires_at"]
    assert conflict["expiry_intent_id"] is None and conflict["expiry_intent_status"] is None
    item, = conflict["payment_attempts"]
    assert item["payment_attempt_id"] == str(attempt.pk) and item["order_id"] == str(order.pk)
    assert item["attempt_number"] == 1 and item["status"] == payment_status and item["is_non_failed"]
    assert item["provider"] == attempt.provider and item["created_at"] and item["updated_at"]
    assert "provider_payment_id" not in item and "private-provider-reference" not in json.dumps(report)
    assert evidence["reservation_record_exists"] and evidence["redis_reservation_status"] == "HELD"
    assert evidence["redis_operation_id"] is None and evidence["redis_operation_type"] is None
    assert evidence["expiry_index_member"] and evidence["expiry_index_score"] > 0
    assert evidence["original_request_exists"] and evidence["original_request_result_status"] == "HELD"
    assert evidence["stock_value"] == 8 and evidence["has_release_decision_at_ms"] is False


@pytest.mark.parametrize(("status", "has_receipt", "severity"), [
    ("PREPARED", True, "CRITICAL"), ("DISPATCHING", False, "HIGH"), ("DISPATCHING", True, "HIGH"),
    ("APPLIED", True, "CRITICAL"),
])
def test_audits_release_evidence_without_resolving_conflict(order, audit, status, has_receipt, severity):
    _advance(_pay(order), "UNKNOWN")
    intent = _legacy_intent(order, status if status != "APPLIED" else "DISPATCHING")
    engine = Inventory(order.reservation.ticket_type_id)
    if has_receipt:
        receipt = _release_receipt(engine, order, intent)
    if status == "APPLIED":
        persist_release(intent, order, order.reservation, "default")

    classification = "MATCHING_RELEASE_RECEIPT" if has_receipt else "HELD_WITHOUT_RELEASE_RECEIPT"
    report = audit()
    conflict, evidence = _only_conflict(report, classification)
    assert conflict["release_intent_status"] == status and conflict["severity"] == severity
    assert report["conflicts_by_release_status"][status] == 1
    assert evidence["stock_value"] == (10 if has_receipt else 8)
    if has_receipt:
        assert evidence["redis_operation_id"] == str(intent.pk)
        assert evidence["release_decision_at_ms"] == receipt["release_decision_at_ms"]
        assert evidence["has_release_decision_at_ms"] and evidence["expiry_index_member"] is False


def test_audit_includes_failed_attempts_and_other_orders_on_reservation(order, audit):
    old = _pay(order)
    _advance(old, "FAILED")
    replacement = _replace(order, _revision(order))
    new = _pay(replacement)
    _advance(new, "UNKNOWN")
    _legacy_intent(order, "PREPARED")

    conflict, _ = _only_conflict(audit(), "HELD_WITHOUT_RELEASE_RECEIPT")
    assert conflict["order_id"] == str(order.pk)
    assert {(row["payment_attempt_id"], row["order_id"], row["status"], row["is_non_failed"])
            for row in conflict["payment_attempts"]} == {
        (str(old.pk), str(order.pk), "FAILED", False),
        (str(new.pk), str(replacement.pk), "UNKNOWN", True),
    }


def test_all_failed_payments_do_not_create_conflicts(order, audit):
    _advance(_pay(order), "FAILED")
    _advance(_pay(order, 2), "FAILED")
    _legacy_intent(order, "PREPARED")
    report = audit()
    assert report["total_conflicts"] == 0 and report["conflicts"] == []
    assert report["total_payment_attempts_by_status"]["FAILED"] == 2


@pytest.mark.parametrize(("variant", "classification"), [
    ("missing", "NO_REDIS_RECORD"),
    ("other-operation", "RELEASE_RECEIPT_OTHER_OPERATION"),
    ("missing-decision", "INCOMPLETE_RELEASE_EVIDENCE"),
    ("late-decision", "INCOMPLETE_RELEASE_EVIDENCE"),
    ("held-decision", "INCOMPLETE_RELEASE_EVIDENCE"),
    ("malformed", "MALFORMED_REDIS_RECORD"),
    ("wrong-type", "MALFORMED_REDIS_RECORD"),
    ("unknown", "UNKNOWN"),
])
def test_audit_classifies_missing_untrusted_and_incomplete_redis_evidence(order, redis_db, audit, variant, classification):
    _pay(order)
    intent = _legacy_intent(order, "PREPARED")
    engine = Inventory(order.reservation.ticket_type_id)
    rid = str(order.reservation_id)
    if variant == "missing":
        redis_db.hdel(engine.keys[1], rid)
    elif variant in ("other-operation", "missing-decision", "late-decision"):
        receipt = _release_receipt(engine, order, intent)
        if variant == "other-operation":
            receipt["operation_id"] = str(uuid4())
        elif variant == "missing-decision":
            receipt.pop("release_decision_at_ms")
        else:
            receipt["release_decision_at_ms"] = receipt["expires_at_ms"]
        redis_db.hset(engine.keys[1], rid, json.dumps(receipt))
    elif variant == "held-decision":
        _corrupt_record(redis_db, engine, order, release_decision_at_ms=0)
    elif variant == "malformed":
        redis_db.hset(engine.keys[1], rid, "private-not-json")
    elif variant == "wrong-type":
        redis_db.set(engine.keys[1], "private-wrong-type")
    else:
        _corrupt_record(redis_db, engine, order, status="CONSUMED")

    report = audit()
    _, evidence = _only_conflict(report, classification)
    if variant == "wrong-type":
        assert evidence["reservation_record_exists"] is None
        assert "reservation_read_error" in evidence["issues"]
    else:
        assert evidence["reservation_record_exists"] == (variant != "missing")
    assert "private-not-json" not in json.dumps(report)
    assert "private-wrong-type" not in json.dumps(report)
    if variant == "other-operation":
        assert evidence["redis_operation_id"] == receipt["operation_id"]
        assert "incomplete_release_evidence_for_intent" in evidence["issues"]


def test_audit_recognizes_verified_expiry_receipt(order, redis_db, audit):
    _advance(_pay(order), "UNKNOWN")
    engine = Inventory(order.reservation.ticket_type_id)
    make_due(engine, order, redis_db)
    assert expire_reservation(order.reservation_id) == "EXPIRED"
    _legacy_intent(order, "PREPARED")

    conflict, evidence = _only_conflict(audit(), "EXPIRE_RECEIPT")
    assert conflict["order_status"] == "RECONCILING"
    assert conflict["reservation_status"] == "EXPIRED" and conflict["expiry_intent_status"] == "APPLIED"
    assert evidence["redis_operation_id"] == conflict["expiry_intent_id"]
    assert evidence["redis_operation_type"] == "EXPIRE" and evidence["expiry_index_member"] is False


def test_one_malformed_record_does_not_stop_other_conflicts(order, redis_db, audit):
    other = _create_order("audit-another-order")
    for candidate in (order, other):
        _pay(candidate)
        _legacy_intent(candidate, "PREPARED")
    engine = Inventory(order.reservation.ticket_type_id)
    redis_db.hset(engine.keys[1], str(order.reservation_id), b'{"status":')

    report = audit()
    assert report["total_conflicts"] == 2
    assert report["conflicts_by_redis_evidence_classification"]["MALFORMED_REDIS_RECORD"] == 1
    assert report["conflicts_by_redis_evidence_classification"]["HELD_WITHOUT_RELEASE_RECEIPT"] == 1


def test_unavailable_redis_preserves_postgres_report(order, audit, settings):
    _pay(order)
    _legacy_intent(order, "DISPATCHING")
    settings.INVENTORY_REDIS_URL = "redis://:private-secret@127.0.0.1:1/4"
    settings.INVENTORY_REDIS_TIMEOUT = 0.2

    report = audit()
    conflict, evidence = _only_conflict(report, "REDIS_UNAVAILABLE")
    assert conflict["reservation_status"] == "HELD" and conflict["payment_attempts"][0]["is_non_failed"]
    assert report["redis_maintenance_state"] == evidence["maintenance_state"] == "REDIS_UNAVAILABLE"
    assert evidence["reservation_record_exists"] is None and evidence["original_request_exists"] is None
    assert "private-secret" not in json.dumps(report)


def test_audit_fails_fast_while_inventory_writer_holds_shared_lock(order, audit):
    _pay(order)
    _legacy_intent(order, "PREPARED")
    held, release = Event(), Event()

    def hold_shared_lock():
        try:
            with inventory_transaction():
                held.set()
                assert release.wait(10)
        finally:
            connections.close_all()

    def run_audit():
        try:
            with pytest.raises(CommandError, match="exclusive inventory audit lock"):
                audit()
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=2) as workers:
        lock_holder = workers.submit(hold_shared_lock)
        try:
            assert held.wait(5)
            workers.submit(run_audit).result(timeout=4)
        finally:
            release.set()
        lock_holder.result(timeout=5)
    assert audit()["total_conflicts"] == 1
