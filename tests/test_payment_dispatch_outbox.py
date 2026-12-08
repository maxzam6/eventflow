from datetime import timedelta
from uuid import UUID, uuid4

import pytest
from django.db import IntegrityError, connection, transaction
from django.db.migrations.executor import MigrationExecutor
from django.db.models.deletion import ProtectedError
from django.utils import timezone

from payments.models import PaymentAttempt, PaymentDispatchOutbox, PaymentDispatchOutboxStatus
from test_inventory import disable_broker_publish, redis_db
from test_payment_attempts import _attempt, _create_order, order


pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def payment_attempt(order):
    return _attempt(order)


def test_creates_outbox_with_payment_attempt_in_one_transaction(order):
    with transaction.atomic():
        attempt = _attempt(order)
        now = timezone.now()
        outbox = PaymentDispatchOutbox.objects.create(payment_attempt=attempt)

    outbox.refresh_from_db()
    assert PaymentAttempt.objects.get(pk=attempt.pk).dispatch_outbox == outbox
    assert isinstance(outbox.pk, UUID)
    assert outbox.status == PaymentDispatchOutboxStatus.PENDING
    assert outbox.publish_attempts == 0
    assert now <= outbox.next_attempt_at <= outbox.created_at <= outbox.updated_at
    assert outbox.publish_lease_until is None and outbox.publish_lease_token is None
    assert outbox.published_at is None
    assert outbox.last_error == ""


def test_rollback_removes_attempt_and_outbox_together(order):
    with transaction.atomic():
        attempt = _attempt(order)
        outbox = PaymentDispatchOutbox.objects.create(payment_attempt=attempt)
        transaction.set_rollback(True)

    assert not PaymentAttempt.objects.filter(pk=attempt.pk).exists()
    assert not PaymentDispatchOutbox.objects.filter(pk=outbox.pk).exists()


def test_payment_attempt_is_protected_from_orm_deletion(payment_attempt):
    outbox = PaymentDispatchOutbox.objects.create(payment_attempt=payment_attempt)
    with pytest.raises(ProtectedError) as error:
        PaymentAttempt.objects.filter(pk=payment_attempt.pk).delete()
    assert list(error.value.protected_objects) == [outbox]
    assert PaymentDispatchOutbox.objects.get(pk=outbox.pk).payment_attempt == payment_attempt


@pytest.mark.parametrize("failure", ["duplicate", "missing"])
@pytest.mark.parametrize("write", ["create", "update", "sql"])
def test_enforces_payment_attempt_reference(payment_attempt, failure, write):
    outbox = PaymentDispatchOutbox.objects.create(payment_attempt=payment_attempt)
    target = payment_attempt.pk if failure == "duplicate" else uuid4()
    if write != "create":
        other = _attempt(_create_order("payment-outbox-other"))
        other_outbox = PaymentDispatchOutbox.objects.create(payment_attempt=other)

    with pytest.raises(IntegrityError) as error, transaction.atomic():
        if write == "create":
            PaymentDispatchOutbox.objects.create(payment_attempt_id=target)
        elif write == "update":
            PaymentDispatchOutbox.objects.filter(pk=other_outbox.pk).update(payment_attempt_id=target)
        else:
            with connection.cursor() as cursor:
                cursor.execute(
                    "UPDATE payments_paymentdispatchoutbox SET payment_attempt_id = %s WHERE id = %s",
                    [target, other_outbox.pk],
                )
    assert error.value.__cause__.sqlstate == ("23505" if failure == "duplicate" else "23503")
    assert PaymentDispatchOutbox.objects.get(payment_attempt=payment_attempt) == outbox
    if write != "create":
        other_outbox.refresh_from_db()
        assert other_outbox.payment_attempt_id == other.pk


def test_dispatch_states_preserve_last_publication_and_leave_worker_lease_alone(payment_attempt):
    outbox = PaymentDispatchOutbox.objects.create(payment_attempt=payment_attempt)
    row = PaymentDispatchOutbox.objects.filter(pk=outbox.pk)
    published_at = timezone.now()
    lease_until = published_at + timedelta(seconds=30)
    lease_token = uuid4()

    assert row.update(
        status=PaymentDispatchOutboxStatus.PUBLISHING,
        publish_lease_until=lease_until, publish_lease_token=lease_token,
    ) == 1
    outbox.refresh_from_db()
    assert outbox.status == PaymentDispatchOutboxStatus.PUBLISHING
    assert outbox.published_at is None

    assert row.update(
        status=PaymentDispatchOutboxStatus.PUBLISHED, published_at=published_at,
        publish_lease_until=None, publish_lease_token=None,
    ) == 1
    outbox.refresh_from_db()
    assert outbox.status == PaymentDispatchOutboxStatus.PUBLISHED
    assert outbox.published_at == published_at

    assert row.update(status=PaymentDispatchOutboxStatus.PENDING) == 1
    outbox.refresh_from_db()
    assert outbox.status == PaymentDispatchOutboxStatus.PENDING
    assert outbox.published_at == published_at

    assert row.update(
        status=PaymentDispatchOutboxStatus.PUBLISHING,
        publish_lease_until=lease_until, publish_lease_token=lease_token,
    ) == 1
    outbox.refresh_from_db()
    assert outbox.status == PaymentDispatchOutboxStatus.PUBLISHING
    assert outbox.published_at == published_at

    assert row.update(
        status=PaymentDispatchOutboxStatus.PENDING, publish_lease_until=None, publish_lease_token=None,
    ) == 1
    outbox.refresh_from_db()
    assert outbox.status == PaymentDispatchOutboxStatus.PENDING
    assert outbox.published_at == published_at
    payment_attempt.refresh_from_db()
    assert payment_attempt.status == "DISPATCHING"
    assert payment_attempt.dispatch_lease_until is None


@pytest.mark.parametrize(
    "status, attempts, lease_until, lease_token, published_at, constraint",
    [
        pytest.param("INVALID", 0, False, False, False, "payment_outbox_status_valid", id="invalid-status"),
        pytest.param("PENDING", -1, False, False, False, None, id="negative-attempts"),
        pytest.param("PUBLISHING", 0, False, False, False, "payment_outbox_publish_lease", id="both-lease-fields-missing"),
        pytest.param("PUBLISHING", 0, False, True, False, "payment_outbox_publish_lease", id="lease-deadline-missing"),
        pytest.param("PUBLISHING", 0, True, False, False, "payment_outbox_publish_lease", id="lease-token-missing"),
        pytest.param("PENDING", 0, True, True, False, "payment_outbox_publish_lease", id="pending-has-lease"),
        pytest.param("PENDING", 0, True, False, False, "payment_outbox_publish_lease", id="pending-has-deadline"),
        pytest.param("PENDING", 0, False, True, False, "payment_outbox_publish_lease", id="pending-has-token"),
        pytest.param("PUBLISHED", 0, True, False, True, "payment_outbox_publish_lease", id="published-has-deadline"),
        pytest.param("PUBLISHED", 0, False, True, True, "payment_outbox_publish_lease", id="published-has-token"),
        pytest.param("PUBLISHED", 0, False, False, False, "payment_outbox_published_at", id="publication-time-missing"),
    ],
)
@pytest.mark.parametrize("write", ["create", "update", "sql"])
def test_database_rejects_invalid_outbox_rows(
    payment_attempt, status, attempts, lease_until, lease_token, published_at, constraint, write,
):
    now = timezone.now()
    values = {
        "status": status,
        "publish_attempts": attempts,
        "publish_lease_until": now + timedelta(seconds=30) if lease_until else None,
        "publish_lease_token": uuid4() if lease_token else None,
        "published_at": now if published_at else None,
    }
    if write != "create":
        PaymentDispatchOutbox.objects.create(payment_attempt=payment_attempt)
    rows = PaymentDispatchOutbox.objects.filter(payment_attempt=payment_attempt).values()
    before = list(rows)
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        if write == "create":
            PaymentDispatchOutbox.objects.create(payment_attempt=payment_attempt, **values)
        elif write == "update":
            rows.update(**values)
        else:
            with connection.cursor() as cursor:
                cursor.execute("""
                    UPDATE payments_paymentdispatchoutbox
                    SET status = %(status)s, publish_attempts = %(publish_attempts)s,
                        publish_lease_until = %(publish_lease_until)s, publish_lease_token = %(publish_lease_token)s,
                        published_at = %(published_at)s
                    WHERE payment_attempt_id = %(attempt_id)s
                """, {**values, "attempt_id": payment_attempt.pk})

    assert error.value.__cause__.sqlstate == "23514"
    if constraint is not None:
        assert error.value.__cause__.diag.constraint_name == constraint
    assert list(rows) == before


def _outbox_partial_indexes():
    with connection.cursor() as cursor:
        cursor.execute("""
            SELECT index_rel.relname, pg_get_expr(i.indpred, i.indrelid),
                   ARRAY(SELECT pg_get_indexdef(i.indexrelid, n, false) FROM generate_series(1, i.indnkeyatts) AS n),
                   i.indisvalid, i.indisready, am.amname
            FROM pg_index i
            JOIN pg_class index_rel ON index_rel.oid = i.indexrelid
            JOIN pg_am am ON am.oid = index_rel.relam
            WHERE i.indrelid = 'payments_paymentdispatchoutbox'::regclass AND i.indpred IS NOT NULL
        """)
        return {name: (predicate, columns, valid, ready, method)
                for name, predicate, columns, valid, ready, method in cursor.fetchall()}


def test_outbox_has_three_status_specific_scan_indexes():
    assert _outbox_partial_indexes() == {
        "payment_outbox_redelivery_idx": (
            "((status)::text = 'PUBLISHED'::text)", ["next_attempt_at", "created_at", "id"], True, True, "btree",
        ),
        "payment_outbox_pending_idx": (
            "((status)::text = 'PENDING'::text)", ["next_attempt_at", "created_at", "id"], True, True, "btree",
        ),
        "payment_outbox_lease_idx": (
            "((status)::text = 'PUBLISHING'::text)", ["publish_lease_until", "created_at", "id"], True, True, "btree",
        ),
        "payment_outbox_published_idx": (
            "((status)::text = 'PUBLISHED'::text)", ["published_at", "created_at", "id"], True, True, "btree",
        ),
    }


def test_outbox_migration_reverses_and_reapplies_without_touching_payment_attempt(payment_attempt):
    previous = [("payments", "0003_require_dispatching_initial_status")]
    outbox_migration = [("payments", "0004_payment_dispatch_outbox")]
    executor = MigrationExecutor(connection)
    latest = executor.loader.graph.leaf_nodes()
    legacy_attempt = executor.loader.project_state(previous).apps.get_model("payments", "PaymentAttempt")
    attempts = legacy_attempt.objects.filter(pk=payment_attempt.pk)
    before = attempts.values().get()
    indexes = _outbox_partial_indexes()
    try:
        for _ in range(2):
            MigrationExecutor(connection).migrate(previous)
            with connection.cursor() as cursor:
                cursor.execute("SELECT to_regclass('payments_paymentdispatchoutbox')")
                assert cursor.fetchone() == (None,)
            assert attempts.values().get() == before

            MigrationExecutor(connection).migrate(outbox_migration)
            assert _outbox_partial_indexes() == {key: value for key, value in indexes.items()
                                                 if key != 'payment_outbox_redelivery_idx'}
            assert not PaymentDispatchOutbox.objects.exists()
            outbox = PaymentDispatchOutbox.objects.create(payment_attempt=payment_attempt)
            assert PaymentDispatchOutbox.objects.get(pk=outbox.pk).payment_attempt_id == payment_attempt.pk
            assert attempts.values().get() == before
    finally:
        MigrationExecutor(connection).migrate(latest)
