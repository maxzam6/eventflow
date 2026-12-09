from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from queue import Queue
from threading import Event
from time import monotonic, sleep
from uuid import UUID, uuid4

import pytest
from django.db import IntegrityError, NotSupportedError, connection, connections, transaction
from django.db.migrations.executor import MigrationExecutor
from django.utils import timezone

from orders.models import Order
from orders.services import create_order
from payments.models import PaymentAttempt, PaymentAttemptStatus
from purchases.services import revise_purchase
from test_inventory import disable_broker_publish, redis_db
from test_orders import open_checkout


pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def order(redis_db, settings):
    settings.TICKET_PRICE_CURRENCY = "USD"
    return _create_order("payment-model")


def _create_order(name):
    _, buyer, purchase = open_checkout(name)
    order, _ = create_order(purchase.pk, user_id=buyer.pk)
    return order


def _attempt(order, **overrides):
    return PaymentAttempt.objects.create(**{
        "order_id": order.pk,
        "reservation_id": order.reservation_id,
        "attempt_number": 1,
        "provider": "test-provider",
        "amount": order.amount,
        "currency": order.currency,
        **overrides,
    })


def _attempt_in_state(order, status, **overrides):
    attempt = _attempt(order, **overrides)
    if status != PaymentAttemptStatus.DISPATCHING:
        PaymentAttempt.objects.filter(pk=attempt.pk).update(
            status=status, **_terminal_times(status, timezone.now()),
        )
        attempt.refresh_from_db()
    return attempt


def _insert_attempt_sql(order, status, *, attempt_number=1):
    attempt_id = uuid4()
    now = timezone.now()
    terminal_times = _terminal_times(status, now)
    with connection.cursor() as cursor:
        cursor.execute("""
            INSERT INTO payments_paymentattempt (
                id, order_id, reservation_id, attempt_number, provider, status, amount, currency,
                created_at, updated_at, succeeded_at, failed_at, dispatch_attempts, reconciliation_attempts,
                last_provider_status, failure_code
            ) VALUES (%s, %s, %s, %s, 'test-provider', %s, %s, %s, %s, %s, %s, %s, 0, 0, '', '')
        """, [
            attempt_id, order.pk, order.reservation_id, attempt_number, status, order.amount, order.currency,
            now, now, terminal_times["succeeded_at"], terminal_times["failed_at"],
        ])
    return attempt_id


def _assert_constraint(error, name):
    assert error.value.__cause__.diag.constraint_name == name


def test_creates_an_attempt_with_locked_terms_and_initial_defaults(order):
    attempt = _attempt(order)
    attempt.refresh_from_db()
    assert isinstance(attempt.pk, UUID) and attempt.pk.version == 4
    assert attempt.order == order and attempt.reservation == order.reservation
    assert attempt.attempt_number == 1 and attempt.status == PaymentAttemptStatus.DISPATCHING
    assert (attempt.amount, attempt.currency) == (order.amount, order.currency)
    assert (attempt.dispatch_attempts, attempt.reconciliation_attempts) == (0, 0)
    assert attempt.created_at and attempt.updated_at
    assert attempt.provider_payment_id is None
    assert all(getattr(attempt, name) is None for name in (
        "succeeded_at", "failed_at", "dispatch_lease_until", "next_reconcile_at",
        "last_reconciled_at", "reconciliation_lease_until",
    ))


@pytest.mark.parametrize("status", ["PENDING", "UNKNOWN", "SUCCEEDED", "FAILED"])
def test_initial_status_rejects_non_dispatching_orm_insert(order, status):
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        PaymentAttempt.objects.create(
            order=order, reservation_id=order.reservation_id, attempt_number=1, provider="test-provider",
            amount=order.amount, currency=order.currency, status=status, **_terminal_times(status, timezone.now()),
        )
    _assert_constraint(error, "payment_attempt_initial_status")
    assert error.value.__cause__.sqlstate == "23514"
    assert not order.payment_attempts.exists()


def test_initial_status_checks_raw_sql_before_snapshot_eligibility(order):
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        _insert_attempt_sql(order, "SUCCEEDED")
    _assert_constraint(error, "payment_attempt_initial_status")
    assert error.value.__cause__.sqlstate == "23514"
    assert not order.payment_attempts.exists()


def test_initial_status_allows_dispatching_raw_sql_insert(order):
    attempt_id = _insert_attempt_sql(order, "DISPATCHING")
    assert order.payment_attempts.get(pk=attempt_id).status == "DISPATCHING"


def test_payments_have_independent_unique_uuids(order):
    first = _attempt(order)
    other = _create_order("payment-uuid-other")
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        _attempt(other, id=first.pk)
    _assert_constraint(error, "payments_paymentattempt_pkey")
    assert _attempt(other).pk != first.pk


def test_attempt_number_is_unique_per_order_across_history(order):
    _attempt_in_state(order, "FAILED")
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        _attempt(order)
    _assert_constraint(error, "payment_attempt_number_sequence")
    assert PaymentAttempt.objects.filter(order=order).count() == 1
    with connection.cursor() as cursor:
        constraints = connection.introspection.get_constraints(cursor, "payments_paymentattempt")
    unique = constraints["payment_attempt_order_number_key"]
    assert unique["unique"] and unique["columns"] == ["order_id", "attempt_number"]


def test_composite_foreign_key_rejects_existing_but_unrelated_reservation(order):
    other = _create_order("payment-reservation-other")
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        _attempt(order, reservation_id=other.reservation_id)
    _assert_constraint(error, "payment_attempt_order_reservation_fk")


@pytest.mark.parametrize(("override", "constraint"), [
    ({"amount": Decimal("-0.001")}, "payment_attempt_amount_nonnegative"),
    ({"amount": Decimal("0.001")}, "payment_attempt_order_terms"),
    ({"currency": "EUR"}, "payment_attempt_order_terms"),
    ({"status": "INVALID"}, "payment_attempt_status_transition"),
    ({"attempt_number": 0}, "payment_attempt_number_positive"),
    ({"status": "SUCCEEDED"}, "payment_attempt_succeeded_at"),
    ({"status": "FAILED"}, "payment_attempt_failed_at"),
    ({"status": "PENDING", "succeeded_at": True}, "payment_attempt_succeeded_at"),
    ({"status": "UNKNOWN", "failed_at": True}, "payment_attempt_failed_at"),
    ({"status": "FAILED", "failed_at": True, "succeeded_at": True}, "payment_attempt_succeeded_at"),
    ({"status": "SUCCEEDED", "succeeded_at": True, "failed_at": True}, "payment_attempt_failed_at"),
])
def test_rejects_invalid_state_and_terms_in_postgresql(order, override, constraint):
    now = timezone.now()
    inputs = {field: now if value is True else value for field, value in override.items()}
    # Exercise terminal-time constraints through UPDATE now that INSERT requires DISPATCHING.
    attempt = _attempt(order) if "status" in inputs else None
    before = list(order.payment_attempts.values())
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        if attempt is None:
            _attempt(order, **inputs)
        else:
            PaymentAttempt.objects.filter(pk=attempt.pk).update(**inputs)
    _assert_constraint(error, constraint)
    assert list(order.payment_attempts.values()) == before


def test_confirmed_failure_allows_another_attempt(order):
    first = _attempt(order)
    now = timezone.now()
    PaymentAttempt.objects.filter(pk=first.pk).update(
        status="FAILED", failed_at=now, provider_payment_id="declined-1", failure_code="DECLINED",
        dispatch_attempts=1, last_provider_status="declined",
    )
    second = _attempt(order, attempt_number=2)
    first.refresh_from_db()
    assert (first.status, first.failed_at, first.provider_payment_id, first.dispatch_attempts) == (
        "FAILED", now, "declined-1", 1,
    )
    assert first.pk != second.pk
    assert set(order.payment_attempts.values_list("attempt_number", "status")) == {(1, "FAILED"), (2, "DISPATCHING")}
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        PaymentAttempt.objects.filter(pk=first.pk).update(status="UNKNOWN", failed_at=None)
    _assert_constraint(error, "payment_attempt_status_transition")
    assert set(order.payment_attempts.values_list("attempt_number", "status")) == {(1, "FAILED"), (2, "DISPATCHING")}


@pytest.mark.parametrize("status", ["DISPATCHING", "PENDING", "UNKNOWN", "SUCCEEDED"])
@pytest.mark.parametrize("incoming", ["DISPATCHING", "FAILED"])
def test_only_failed_history_allows_creation(order, status, incoming):
    existing = _attempt_in_state(order, status)
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        if incoming == "DISPATCHING":
            _attempt(order, attempt_number=2)
        else:
            _insert_attempt_sql(order, incoming, attempt_number=2)
    constraint = "payment_attempt_prior_failed" if incoming == "DISPATCHING" else "payment_attempt_initial_status"
    _assert_constraint(error, constraint)
    assert order.payment_attempts.get().pk == existing.pk


def test_provider_id_is_unique_per_provider_and_nullable(order):
    _attempt(order, provider_payment_id="provider-reference")
    other = _create_order("payment-provider-other")
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        _attempt(other, provider_payment_id="provider-reference")
    _assert_constraint(error, "payment_attempt_provider_id_key")
    assert _attempt(other, provider="other-provider", provider_payment_id="provider-reference")
    for name in ("payment-null-one", "payment-null-two"):
        assert _attempt(_create_order(name)).provider_payment_id is None


@pytest.mark.parametrize("field", ["id", "order_id", "reservation_id", "attempt_number", "provider", "amount", "currency"])
def test_update_cannot_change_payment_attempt_identity_or_terms(order, field):
    attempt = _attempt(order)
    value = {
        "id": uuid4(), "order_id": uuid4(), "reservation_id": uuid4(), "attempt_number": 2,
        "provider": "another", "amount": attempt.amount + Decimal("0.001"), "currency": "EUR",
    }[field]
    original = getattr(attempt, field)
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        PaymentAttempt.objects.filter(pk=attempt.pk).update(**{field: value})
    _assert_constraint(error, "payment_attempt_immutable")
    attempt.refresh_from_db()
    assert getattr(attempt, field) == original


_ALLOWED_TRANSITIONS = {
    "DISPATCHING": {"DISPATCHING", "PENDING", "UNKNOWN", "SUCCEEDED", "FAILED"},
    "PENDING": {"PENDING", "UNKNOWN", "SUCCEEDED", "FAILED"},
    "UNKNOWN": {"UNKNOWN", "PENDING", "SUCCEEDED", "FAILED"},
    "SUCCEEDED": {"SUCCEEDED"},
    "FAILED": {"FAILED"},
}


def _terminal_times(status, timestamp):
    return {
        "succeeded_at": timestamp if status == "SUCCEEDED" else None,
        "failed_at": timestamp if status == "FAILED" else None,
    }


@pytest.mark.parametrize("current", PaymentAttemptStatus.values)
@pytest.mark.parametrize("target", PaymentAttemptStatus.values)
def test_payment_status_transition_matrix_via_queryset_update(order, current, target):
    now = timezone.now()
    attempt = _attempt_in_state(order, current)
    before = PaymentAttempt.objects.values().get(pk=attempt.pk)
    row = PaymentAttempt.objects.filter(pk=attempt.pk)
    changes = {
        "status": target,
        **_terminal_times(target, now),
        "dispatch_attempts": 2,
        "dispatch_lease_until": now,
        "dispatch_lease_token": uuid4(),
        "reconciliation_attempts": 3,
        "last_reconciled_at": now,
    }

    if target in _ALLOWED_TRANSITIONS[current]:
        assert row.update(**changes) == 1
        assert row.values().get() == {**before, **changes}
    else:
        with pytest.raises(IntegrityError) as error, transaction.atomic():
            row.update(**changes)
        _assert_constraint(error, "payment_attempt_status_transition")
        assert error.value.__cause__.sqlstate == "23514"
        assert row.values().get() == before


@pytest.mark.parametrize("method", ["queryset", "sql"])
def test_payment_attempt_delete_is_rejected_by_postgresql(order, method):
    attempt = _attempt(order)
    before = PaymentAttempt.objects.values().get(pk=attempt.pk)

    with pytest.raises(IntegrityError) as error, transaction.atomic():
        if method == "queryset":
            PaymentAttempt.objects.filter(pk=attempt.pk).delete()
        else:
            with connection.cursor() as cursor:
                cursor.execute("DELETE FROM payments_paymentattempt WHERE id = %s", [attempt.pk])

    _assert_constraint(error, "payment_attempt_delete_forbidden")
    assert error.value.__cause__.sqlstate == "23514"
    assert PaymentAttempt.objects.values().get(pk=attempt.pk) == before


def test_provider_id_allows_first_assignment_and_identical_updates(order):
    attempt = _attempt(order)
    assert attempt.provider_payment_id is None
    row = PaymentAttempt.objects.filter(pk=attempt.pk)
    for _ in range(2):
        assert row.update(provider_payment_id="provider-reference") == 1
        assert row.values_list("provider_payment_id", flat=True).get() == "provider-reference"


@pytest.mark.parametrize("replacement", [None, "another-reference"], ids=["clear", "replace"])
def test_provider_id_cannot_change_after_assignment(order, replacement):
    attempt = _attempt(order, provider_payment_id="provider-reference")
    row = PaymentAttempt.objects.filter(pk=attempt.pk)
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        row.update(provider_payment_id=replacement)
    _assert_constraint(error, "payment_attempt_provider_id_immutable")
    assert error.value.__cause__.sqlstate == "23514"
    assert row.values_list("provider_payment_id", flat=True).get() == "provider-reference"


@pytest.mark.parametrize("write", ["insert", "update"])
def test_provider_id_rejects_empty_string(order, write):
    attempt = _attempt(order) if write == "update" else None
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        if attempt is None:
            _attempt(order, provider_payment_id="")
        else:
            PaymentAttempt.objects.filter(pk=attempt.pk).update(provider_payment_id="")
    _assert_constraint(error, "payment_attempt_provider_id_nonempty")
    assert list(order.payment_attempts.values_list("provider_payment_id", flat=True)) == (
        [] if attempt is None else [None]
    )


@pytest.mark.parametrize("first_status", ["DISPATCHING", "SUCCEEDED"])
def test_concurrent_inserts_serialize_across_active_and_superseded_orders(order, first_status):
    revision, _ = revise_purchase(
        order.purchase_request_id, user_id=order.reservation.user_id, idempotency_key=uuid4(),
    )
    other, _ = create_order(revision.pk, user_id=order.reservation.user_id)
    assert other.pk != order.pk and other.reservation_id == order.reservation_id
    order.refresh_from_db()
    assert order.status == "SUPERSEDED" and other.status == "PENDING_PAYMENT"
    inserted = Event()
    commit_insert = Event()
    contender_pid = Queue()

    def insert_first():
        db = connections["default"]
        try:
            with transaction.atomic():
                attempt = _attempt_in_state(other, first_status)
                inserted.set()
                assert commit_insert.wait(10)
            return attempt.pk
        finally:
            db.close()

    def insert_second():
        db = connections["default"]
        try:
            db.ensure_connection()
            contender_pid.put(db.connection.info.backend_pid)
            with pytest.raises(IntegrityError) as error, transaction.atomic():
                _attempt(order)
            _assert_constraint(error, "payment_attempt_order_ineligible")
        finally:
            db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(insert_first)
        try:
            assert inserted.wait(10)
            second = pool.submit(insert_second)
            pid = contender_pid.get(timeout=10)
            until = monotonic() + 5
            with connection.cursor() as cursor:
                while monotonic() < until:
                    cursor.execute("SELECT pg_blocking_pids(%s)", [pid])
                    if cursor.fetchone()[0]:
                        break
                    sleep(0.02)
                else:
                    pytest.fail("The second PostgreSQL connection did not wait for the uncommitted attempt")
        finally:
            commit_insert.set()
        winner = first.result(10)
        second.result(10)
    assert PaymentAttempt.objects.get(reservation_id=order.reservation_id).pk == winner


@pytest.mark.parametrize("isolation", ["REPEATABLE READ", "SERIALIZABLE"])
def test_fixed_transaction_snapshot_cannot_claim_a_payment_slot(order, isolation):
    with pytest.raises(NotSupportedError, match="requires a fresh transaction snapshot"), transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(f"SET TRANSACTION ISOLATION LEVEL {isolation}")
        _attempt(order)
    assert not order.payment_attempts.exists()


def _schema():
    with connection.cursor() as cursor:
        cursor.execute("""
            SELECT to_regclass('payments_paymentattempt') IS NOT NULL,
                   to_regprocedure('payments_guard_attempt_write()') IS NOT NULL,
                   to_regprocedure('payments_check_order_terms()') IS NOT NULL
        """)
        objects = cursor.fetchone()
        cursor.execute("""
            SELECT conname, pg_get_constraintdef(oid)
            FROM pg_constraint
            WHERE conname IN ('order_reservation_identity_key', 'payment_attempt_order_reservation_fk')
        """)
        return objects, dict(cursor.fetchall())


def test_payment_migrations_reverse_and_reapply_without_touching_orders(order):
    order_before = Order.objects.values().get(pk=order.pk)
    before = [("payments", None), ("orders", "0004_release_intent_rejection_reason")]
    executor = MigrationExecutor(connection)
    latest = executor.loader.graph.leaf_nodes()
    try:
        legacy_state = executor.migrate(before)
        assert _schema() == ((False, False, False), {})
        legacy_order = legacy_state.apps.get_model("orders", "Order").objects.values().get(pk=order.pk)
        assert "payment_protocol" not in legacy_order
        assert legacy_order == {key: value for key, value in order_before.items() if key != "payment_protocol"}

        MigrationExecutor(connection).migrate(latest)
        objects, definitions = _schema()
        assert objects == (True, True, True)
        assert definitions["order_reservation_identity_key"] == "UNIQUE (order_id, reservation_id)"
        assert definitions["payment_attempt_order_reservation_fk"] == (
            "FOREIGN KEY (order_id, reservation_id) REFERENCES orders_order(order_id, reservation_id)"
        )
        with connection.cursor() as cursor:
            cursor.execute("SELECT indexname, indexdef FROM pg_indexes WHERE tablename='payments_paymentattempt'")
            indexes = dict(cursor.fetchall())
        predicates = {
            "payment_attempt_one_unresolved": ("DISPATCHING", "PENDING", "UNKNOWN"),
            "payment_attempt_one_success": ("SUCCEEDED",),
            "payment_attempt_provider_id_key": ("provider_payment_id IS NOT NULL",),
            "payment_dispatch_lease_idx": ("dispatch_lease_until IS NOT NULL", "DISPATCHING"),
            "payment_reconcile_due_idx": ("next_reconcile_at IS NOT NULL", "PENDING", "UNKNOWN"),
            "payment_reconcile_lease_idx": ("reconciliation_lease_until IS NOT NULL", "PENDING", "UNKNOWN"),
        }
        for index_name, conditions in predicates.items():
            _, predicate = indexes[index_name].split(" WHERE ")
            assert all(condition in predicate for condition in conditions)
        assert _attempt(order).order_id == order.pk
        assert Order.objects.values().get(pk=order.pk) == order_before
    finally:
        MigrationExecutor(connection).migrate(latest)


def _guard_definitions():
    with connection.cursor() as cursor:
        cursor.execute("""
            SELECT pg_get_functiondef('payments_guard_attempt_write()'::regprocedure),
                   to_regprocedure('payments_reject_attempt_delete()') IS NOT NULL,
                   EXISTS (
                       SELECT 1 FROM pg_trigger
                       WHERE tgrelid = 'payments_paymentattempt'::regclass
                         AND tgname = 'payment_attempt_delete_guard'
                   ),
                   EXISTS (
                       SELECT 1 FROM pg_constraint
                       WHERE conrelid = 'payments_paymentattempt'::regclass
                         AND conname = 'payment_attempt_provider_id_nonempty'
                   )
        """)
        return cursor.fetchone()


def test_integrity_guards_migration_reverses_and_reapplies_on_existing_attempt(order):
    attempt = _attempt_in_state(order, "SUCCEEDED", provider_payment_id="provider-reference")
    row = PaymentAttempt.objects.filter(pk=attempt.pk)
    before = row.values().get()
    hardened = _guard_definitions()
    assert hardened[1:] == (True, True, True)
    before_hardening = [("payments", "0001_initial")]
    latest = MigrationExecutor(connection).loader.graph.leaf_nodes()
    try:
        legacy_state = MigrationExecutor(connection).migrate(before_hardening)
        legacy_attempt = legacy_state.apps.get_model("payments", "PaymentAttempt")
        legacy_row = legacy_attempt.objects.filter(pk=attempt.pk)
        legacy = _guard_definitions()
        assert legacy[1:] == (False, False, False)
        assert legacy[0] != hardened[0]
        assert legacy_row.values().get() == {key: before[key] for key in legacy_row.values().get()}

        # Exercise the restored permissions while retaining the real audit row for reapplication.
        with transaction.atomic():
            assert legacy_row.update(status="UNKNOWN", succeeded_at=None, provider_payment_id="") == 1
            assert legacy_row.delete()[0] == 1
            assert not legacy_row.exists()
            transaction.set_rollback(True)

        MigrationExecutor(connection).migrate(latest)
        assert _guard_definitions() == hardened
        assert row.values().get() == before
        with pytest.raises(IntegrityError) as error, transaction.atomic():
            row.delete()
        _assert_constraint(error, "payment_attempt_delete_forbidden")
        assert row.values().get() == before
    finally:
        MigrationExecutor(connection).migrate(latest)


def test_initial_status_migration_round_trip_preserves_historical_attempts(order):
    other = _create_order("payment-initial-status-legacy")
    candidate = _create_order("payment-initial-status-candidate")
    legacy_target = [("payments", "0002_payment_attempt_integrity_guards")]
    latest = MigrationExecutor(connection).loader.graph.leaf_nodes()
    try:
        state = MigrationExecutor(connection).migrate(legacy_target)
        legacy_attempts = state.apps.get_model("payments", "PaymentAttempt").objects.order_by("id")
        columns = [field.attname for field in legacy_attempts.model._meta.concrete_fields]
        legacy = _guard_definitions()
        assert legacy[1:] == (True, True, True)
        assert "payment_attempt_initial_status" not in legacy[0]
        _insert_attempt_sql(order, "SUCCEEDED")
        _insert_attempt_sql(other, "PENDING")
        with pytest.raises(IntegrityError) as error, transaction.atomic():
            _insert_attempt_sql(candidate, "INVALID")
        _assert_constraint(error, "payment_attempt_status_valid")
        before = list(legacy_attempts.values(*columns))

        MigrationExecutor(connection).migrate(latest)
        hardened = _guard_definitions()
        assert hardened[1:] == legacy[1:]
        assert "payment_attempt_initial_status" in hardened[0]
        assert list(PaymentAttempt.objects.order_by("id").values(*columns)) == before
        with pytest.raises(IntegrityError) as error, transaction.atomic():
            _insert_attempt_sql(candidate, "FAILED")
        _assert_constraint(error, "payment_attempt_initial_status")

        MigrationExecutor(connection).migrate(legacy_target)
        assert _guard_definitions() == legacy
        assert list(legacy_attempts.values(*columns)) == before
        with transaction.atomic():
            attempt_id = _insert_attempt_sql(candidate, "FAILED")
            assert legacy_attempts.get(pk=attempt_id).status == "FAILED"
            transaction.set_rollback(True)

        MigrationExecutor(connection).migrate(latest)
        assert _guard_definitions() == hardened
        with pytest.raises(IntegrityError) as error, transaction.atomic():
            _insert_attempt_sql(candidate, "FAILED")
        _assert_constraint(error, "payment_attempt_initial_status")
        assert list(PaymentAttempt.objects.order_by("id").values(*columns)) == before
    finally:
        MigrationExecutor(connection).migrate(latest)
