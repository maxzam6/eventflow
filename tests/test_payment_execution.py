import os
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from threading import Barrier, Event, Thread
from time import monotonic, sleep
from uuid import uuid4

import pytest
from django.core.management import call_command
from django.db import DatabaseError, IntegrityError, connection, connections, transaction
from django.db.models.functions import Now
from psycopg import Error as PsycopgError, connect, sql
from redis import Redis

from eventflow.celery import app
from inventory import services as inventory
from inventory.coordination import recovery_lock
from inventory.models import Reservation
from inventory.reservation_service import expire_reservation
from orders.models import Order, OrderStatus
from orders.services import OrderError, create_order
from payments import dispatcher, execution
from payments.models import PaymentAttempt, PaymentCaptureObservation, PaymentDispatchGate, PaymentProviderAccount
from payments.provider_emulator import (
    CONVERSION_VERSION, ENVIRONMENT, PROVIDER, EmulatorClient, EmulatorLedger, ProviderNotAccepted, ProviderRequestRejected,
    ProviderUncertain, SendTerms, encode_amount, make_emulator_server,
)
from payments.services import create_payment_attempt_with_outbox
from payments.management.commands.configure_payment_worker import FUNCTIONS
from purchases import quotes
from purchases.models import PurchaseRequest
from purchases.services import revise_purchase
from test_inventory import disable_broker_publish, inventory_redis_snapshot, redis_db
from test_payment_attempts import _create_order, order
from test_orders import open_checkout
from test_release_intents import make_due


@pytest.fixture
def simulator(settings, tmp_path):
    ledger = EmulatorLedger(tmp_path / "provider.sqlite3")
    with make_emulator_server(0, ledger) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        settings.PAYMENT_EMULATOR_ENABLED = True
        settings.PAYMENT_EMULATOR_ACCOUNT = "merchant-a"
        settings.PAYMENT_EMULATOR_PORT = server.server_port
        settings.PAYMENT_EMULATOR_TIMEOUT_SECONDS = 1
        settings.PAYMENT_EXECUTION_LEASE_SECONDS = 20
        try:
            yield ledger, EmulatorClient(server.server_port, 1)
        finally:
            server.shutdown()
            thread.join(4)


@pytest.fixture
def runtime_role(settings):
    with Redis.from_url(settings.CELERY_BROKER_URL) as broker:
        broker.delete(dispatcher.PAYMENT_EXECUTION_QUEUE)
    worker = "r2_worker_" + uuid4().hex[:10]
    owner = "r2_owner_" + uuid4().hex[:10]
    password = uuid4().hex
    with connection.cursor() as cursor:
        migration = sql.Identifier(connection.settings_dict["USER"])
        cursor.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(sql.Identifier(worker), sql.Literal(password)))
        cursor.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(sql.Identifier(owner)))
        cursor.execute(sql.SQL(
            "GRANT UPDATE (dispatch_lease_token, dispatch_lease_until, reconciliation_lease_token, "
            "reconciliation_lease_until, dispatch_attempts, reconciliation_attempts, updated_at) "
            "ON payments_paymentattempt TO {}"
        ).format(sql.Identifier(worker)))
    try:
        call_command("configure_payment_worker", worker, owner)
        yield worker, password, str(connection.settings_dict["NAME"])
    finally:
        with connection.cursor() as cursor:
            for signature in FUNCTIONS:
                cursor.execute(sql.SQL("ALTER FUNCTION " + signature + " OWNER TO {}").format(migration))
            for role in (worker, owner):
                cursor.execute(sql.SQL("DROP OWNED BY {}").format(sql.Identifier(role)))
                cursor.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))


@pytest.fixture
def runtime_worker(runtime_role, settings, simulator, tmp_path):
    worker, password, database = runtime_role
    source = """
import os
import sys
import django
django.setup()
from inventory import services
from eventflow.celery import app
from payments import execution

services.PREFIX = sys.argv[1]
if sys.argv[2] == "before_result":
    def crash(*args, **kwargs):
        os._exit(73)
    execution._finish = crash
app.worker_main(["worker", "--pool=solo", "--concurrency=1", "--loglevel=INFO",
                 "--without-gossip", "--without-mingle", "-Q", sys.argv[3], "-n", sys.argv[4]])
"""
    starts = 0

    @contextmanager
    def start(
        mode="", *, merchant=None, rejected=None, enabled=True,
        queue=dispatcher.PAYMENT_EXECUTION_QUEUE, hostname="payment-test@%h",
    ):
        nonlocal starts
        starts += 1
        log = tmp_path / f"worker-{starts}.log"
        env = {
            **os.environ, "POSTGRES_DB": database, "POSTGRES_USER": worker,
            "POSTGRES_PASSWORD": password, "PAYMENT_WORKER_DB_ROLE": worker,
            "PAYMENT_EMULATOR_ENABLED": "1" if enabled else "0", "PAYMENT_OUTBOX_DISPATCH_ENABLED": "1",
            "PAYMENT_EMULATOR_PORT": str(settings.PAYMENT_EMULATOR_PORT),
            "PAYMENT_EMULATOR_ACCOUNT": merchant or settings.PAYMENT_EMULATOR_ACCOUNT,
            "PAYMENT_EMULATOR_TIMEOUT_SECONDS": str(settings.PAYMENT_EMULATOR_TIMEOUT_SECONDS),
            "PAYMENT_EXECUTION_LEASE_SECONDS": str(settings.PAYMENT_EXECUTION_LEASE_SECONDS),
            "PAYMENT_EXECUTION_REDELIVERY_SECONDS": str(settings.PAYMENT_EXECUTION_REDELIVERY_SECONDS),
            "PAYMENT_QUERY_RETRY_BASE_SECONDS": str(settings.PAYMENT_QUERY_RETRY_BASE_SECONDS),
        }
        with log.open("wb") as output:
            process = subprocess.Popen(
                [sys.executable, "-c", source, inventory.PREFIX, mode, queue, hostname],
                env=env, stdout=output, stderr=subprocess.STDOUT,
            )
            try:
                _wait(lambda: "ready." in log.read_text() or process.poll() is not None, "Worker startup")
                if rejected:
                    assert process.wait(8) != 0
                    assert "ready." not in log.read_text()
                    assert rejected in log.read_text()
                else:
                    assert process.poll() is None, log.read_text()
                yield process, log
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(8)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(5)
                print(log.read_text())

    return start


def _wait(predicate, message, timeout=10):
    limit = monotonic() + timeout
    while monotonic() < limit:
        if predicate():
            return
        sleep(0.04)
    pytest.fail(message)


@pytest.fixture
def payment(order, simulator):
    account = _account("merchant-a")
    execution.set_dispatch_gate(True)
    return _attempt(order), account


def _attempt(order):
    return create_payment_attempt_with_outbox(order_id=order.pk, attempt_number=1, provider=PROVIDER)


def _account(key, environment=ENVIRONMENT):
    return PaymentProviderAccount.objects.create(provider=PROVIDER, environment=environment, merchant_account_key=key)


def _race(function):
    barrier = Barrier(2)

    def action():
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_backend_pid()")
            pid, = cursor.fetchone()
        barrier.wait(5)
        return pid, function()

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(_pg_call, action) for _ in range(2)]
        first, second = (future.result(8) for future in futures)
    assert first[0] != second[0]
    return [first[1], second[1]]


def _due_outbox(attempt):
    from payments.models import PaymentDispatchOutbox

    PaymentDispatchOutbox.objects.filter(payment_attempt=attempt).update(
        next_attempt_at=Now() - timedelta(seconds=1),
    )


def _wake_scan():
    app.send_task("payments.tasks.scan_payment_outbox", queue=dispatcher.PAYMENT_EXECUTION_QUEUE)


def _wake_until(predicate, message):
    limit = monotonic() + 12
    while monotonic() < limit:
        if predicate():
            return
        _wake_scan()
        sleep(0.20)
    pytest.fail(message)


def _capture_count(ledger):
    with closing(sqlite3.connect(ledger.path)) as db:
        return db.execute("SELECT count(*) FROM capture").fetchone()[0]


def _expire_lease(attempt):
    rows = PaymentAttempt.objects.filter(pk=attempt.pk)
    cutoff = Now() - timedelta(seconds=1)
    rows.filter(dispatch_lease_token__isnull=False).update(dispatch_lease_until=cutoff)
    rows.filter(reconciliation_lease_token__isnull=False).update(reconciliation_lease_until=cutoff)
    rows.filter(next_reconcile_at__isnull=False).update(next_reconcile_at=cutoff)


def _pg_call(function):
    try:
        return function()
    finally:
        connections.close_all()


@pytest.mark.parametrize(("amount", "currency", "wire"), [
    ("10.1200", "USD", "1012"), ("5", "JPY", "5"), ("0.125", "KWD", "125"),
    ("999999999999999999999999999999999.999", "KWD", "9" * 36),
])
def test_conversion_is_exact(amount, currency, wire):
    assert encode_amount(Decimal(amount), currency) == wire


@pytest.mark.parametrize(("amount", "currency"), [
    (1.1, "USD"), (Decimal("1.0001"), "KWD"), (Decimal("1.001"), "USD"),
    (Decimal("0.1"), "JPY"), (Decimal("1e33"), "KWD"), (Decimal("NaN"), "USD"), (Decimal("2"), "XXX"),
])
def test_rejects_inexact_or_unsupported_amounts(amount, currency):
    with pytest.raises(ValueError):
        encode_amount(amount, currency)


def test_emulator_scope_deadline_idempotence_and_conflicting_terms(simulator, monkeypatch):
    ledger, client = simulator
    now = datetime.now(UTC)
    deadline = now + timedelta(seconds=10)
    terms = SendTerms("merchant-a", str(uuid4()), "100", "USD", CONVERSION_VERSION, deadline.isoformat())
    with ThreadPoolExecutor(max_workers=2) as pool:
        ids = list(pool.map(client.create_payment, [terms, terms]))
    assert ids[0] == ids[1]
    other = replace(terms, account="merchant-b")
    assert client.query_payment(other) is None
    assert client.create_payment(other) != ids[0]
    monkeypatch.setattr(ledger, "clock", lambda: deadline)
    assert client.create_payment(terms) == ids[0]
    assert client.query_payment(terms) == ids[0]
    with pytest.raises(ProviderRequestRejected):
        client.create_payment(replace(terms, amount="102"))
    rejected = replace(terms, idempotency_key=str(uuid4()))
    with pytest.raises(ProviderNotAccepted) as error:
        client.create_payment(rejected)
    assert error.value.decided_at == deadline
    monkeypatch.setattr(ledger, "clock", lambda: now)
    with pytest.raises(ProviderNotAccepted):
        client.create_payment(rejected)
    with pytest.raises(ProviderNotAccepted):
        client.query_payment(rejected)
    assert EmulatorLedger(ledger.path).query(rejected.account, rejected.idempotency_key)[0] == 410
    with pytest.raises(ProviderRequestRejected):
        client.create_payment(replace(rejected, amount="102"))
    assert client.query_payment(other) is not None
    assert _capture_count(ledger) == 2


def test_adapter_refuses_noncanonical_identifiers(simulator, monkeypatch):
    ledger, client = simulator
    create = ledger.create

    def malformed(terms):
        status, response = create(terms)
        return status, {**response, "provider_payment_id": response["provider_payment_id"] + "\t"}

    monkeypatch.setattr(ledger, "create", malformed)
    terms = SendTerms(
        "merchant-a", str(uuid4()), "100", "USD", CONVERSION_VERSION,
        (datetime.now(UTC) + timedelta(seconds=10)).isoformat(),
    )
    with pytest.raises(ProviderUncertain):
        client.create_payment(terms)
    assert client.query_payment(terms).startswith("emu_")


@pytest.mark.django_db(transaction=True)
def test_normal_execution_reaches_real_worker_without_fulfilling(payment, simulator, redis_db, settings, runtime_worker):
    attempt, account = payment
    ledger, _ = simulator
    settings.PAYMENT_OUTBOX_DISPATCH_ENABLED = True
    before = inventory_redis_snapshot(redis_db)
    with runtime_worker() as (_, log):
        assert dispatcher.dispatch_payment_outbox()["published"] == 1
        _wait(lambda: PaymentAttempt.objects.filter(pk=attempt.pk, status="PENDING").exists(), "Payment worker")
        assert "session_user=r2_worker_" in log.read_text()

    attempt.refresh_from_db()
    assert (attempt.provider_account_ref_id, attempt.last_provider_status) == (account.pk, "EMULATOR_CAPTURED")
    assert attempt.provider_dispatch_amount == encode_amount(attempt.amount, attempt.currency)
    assert attempt.provider_acceptance_deadline == min(attempt.order.expires_at, attempt.reservation.expires_at)
    assert attempt.order.status == OrderStatus.PENDING_PAYMENT and attempt.order.paid_at is None
    assert attempt.reservation.status == Reservation.Status.HELD and inventory_redis_snapshot(redis_db) == before
    assert _capture_count(ledger) == 1
    assert execution.execute(attempt.pk) == "not_claimed"


@pytest.mark.django_db(transaction=True)
def test_duplicate_lease_and_closed_gate_do_not_grant_new_send(payment, simulator, monkeypatch):
    attempt, _ = payment
    second = _attempt(_create_order("emulator-after-close"))
    ledger, _ = simulator
    start = Event()
    finish = Event()
    create = EmulatorClient.create_payment

    def blocked(client, terms):
        assert connection.get_autocommit() and not connection.in_atomic_block
        # A different connection can hold the exclusive inventory lock during HTTP I/O.
        assert _pg_call_elsewhere()
        start.set()
        assert finish.wait(5)
        return create(client, terms)

    def _pg_call_elsewhere():
        def test_lock():
            with recovery_lock():
                return True

        with ThreadPoolExecutor(max_workers=1) as other:
            return other.submit(_pg_call, test_lock).result(5)

    monkeypatch.setattr(EmulatorClient, "create_payment", blocked)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(_pg_call, lambda: execution.execute(attempt.pk))
        try:
            assert start.wait(5)
            assert pool.submit(_pg_call, lambda: execution.execute(attempt.pk)).result(5) == "not_claimed"
            execution.set_dispatch_gate(False)
            assert execution.execute(second.pk) == "not_authorized"
            second.refresh_from_db()
            assert second.provider_dispatch_started_at is None
        finally:
            finish.set()
        assert first.result(7) == "EMULATOR_CAPTURED"
    assert _capture_count(ledger) == 1


@pytest.mark.django_db(transaction=True)
def test_timeout_then_query_uses_original_account_and_fences_stale_write(payment, simulator, settings, monkeypatch):
    attempt, account = payment
    ledger, _ = simulator
    create = ledger.create
    committed = Event()
    return_reply = Event()
    settings.PAYMENT_EMULATOR_TIMEOUT_SECONDS = 0.15

    def delayed(terms):
        response = create(terms)
        committed.set()
        return_reply.wait(5)
        return response

    monkeypatch.setattr(ledger, "create", delayed)
    assert execution.execute(attempt.pk) == "EMULATOR_UNCERTAIN"
    assert committed.is_set()
    return_reply.set()

    attempt.refresh_from_db()
    assert attempt.status == "UNKNOWN" and attempt.provider_account_ref_id == account.pk
    settings.PAYMENT_EMULATOR_ACCOUNT = _account("merchant-b").merchant_account_key
    settings.PAYMENT_EMULATOR_TIMEOUT_SECONDS = 1
    _expire_lease(attempt)
    old = execution._claim(attempt.pk, "default")
    assert old is not None
    _expire_lease(attempt)
    assert execution.execute(attempt.pk) == "EMULATOR_CAPTURED"
    assert execution._finish(attempt.pk, old, "default", outcome="EMULATOR_UNCERTAIN") == "stale"
    attempt.refresh_from_db()
    assert attempt.status == "PENDING" and attempt.provider_account_ref_id == account.pk
    assert _capture_count(ledger) == 1


@pytest.mark.parametrize("crash", ["before_authorization", "before_request", "after_capture"])
@pytest.mark.django_db(transaction=True)
def test_recovers_from_worker_process_exit(payment, simulator, settings, crash):
    attempt, _ = payment
    ledger, _ = simulator
    source = '''
import os
import sys
import django
django.setup()
from inventory import services
from payments import execution
services.PREFIX = sys.argv[2]
mode = sys.argv[3]
if mode == "before_authorization":
    execution._authorize = lambda *args: os._exit(73)
elif mode == "before_request":
    execution.EmulatorClient.create_payment = lambda *args: os._exit(73)
else:
    send = execution.EmulatorClient.create_payment
    def die_after_capture(self, terms):
        send(self, terms)
        os._exit(73)
    execution.EmulatorClient.create_payment = die_after_capture
execution.execute(sys.argv[1])
'''
    result = subprocess.run(
        [sys.executable, "-c", source, str(attempt.pk), inventory.PREFIX, crash],
        env={
            **os.environ, "POSTGRES_DB": connection.settings_dict["NAME"], "PAYMENT_EMULATOR_ENABLED": "1",
            "PAYMENT_EMULATOR_PORT": str(settings.PAYMENT_EMULATOR_PORT),
            "PAYMENT_EMULATOR_ACCOUNT": settings.PAYMENT_EMULATOR_ACCOUNT,
        },
        timeout=12,
    )
    assert result.returncode == 73
    attempt.refresh_from_db()
    assert bool(attempt.provider_dispatch_started_at) == (crash != "before_authorization")
    assert _capture_count(ledger) == (crash == "after_capture")
    _expire_lease(attempt)
    outcome = execution.execute(attempt.pk)
    if crash == "before_request":
        assert outcome == "EMULATOR_UNCERTAIN" and _capture_count(ledger) == 0
    else:
        assert outcome == "EMULATOR_CAPTURED" and _capture_count(ledger) == 1


@pytest.mark.django_db(transaction=True)
def test_insert_and_immutable_fields(order, simulator):
    account = _account("merchant-a")
    now = datetime.now(UTC)
    fields = {
        "provider_dispatch_started_at": now,
        "provider_acceptance_deadline": now + timedelta(seconds=1),
        "provider_dispatch_amount": "100", "provider_dispatch_currency": "USD",
        "provider_conversion_version": CONVERSION_VERSION,
    }
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        PaymentAttempt.objects.create(
            order=order, reservation_id=order.reservation_id, amount=order.amount,
            currency=order.currency, attempt_number=1, provider=PROVIDER, provider_account_ref=account, **fields,
        )
    assert error.value.__cause__.diag.constraint_name == "payment_attempt_initial_dispatch_terms"
    with pytest.raises(IntegrityError) as error, transaction.atomic(), connection.cursor() as cursor:
        cursor.execute(
            "INSERT INTO payments_paymentattempt "
            "(id,order_id,reservation_id,attempt_number,provider,status,amount,currency,created_at,updated_at,"
            "dispatch_attempts,reconciliation_attempts,last_provider_status,failure_code,provider_dispatch_amount) "
            "VALUES (%s,%s,%s,1,%s,'DISPATCHING',%s,%s,now(),now(),0,0,'','','100')",
            [uuid4(), order.pk, order.reservation_id, PROVIDER, order.amount, order.currency],
        )
    assert error.value.__cause__.diag.constraint_name == "payment_attempt_initial_dispatch_terms"

    attempt = PaymentAttempt.objects.create(
        order=order, reservation_id=order.reservation_id, amount=order.amount,
        currency=order.currency, attempt_number=1, provider=PROVIDER, provider_account_ref=account,
    )
    with pytest.raises(IntegrityError), transaction.atomic():
        PaymentAttempt.objects.filter(pk=attempt.pk).update(provider_account_ref=None)
    execution.set_dispatch_gate(True)
    assert execution.execute(attempt.pk) == "EMULATOR_CAPTURED"
    attempt.refresh_from_db()
    attempt.provider_conversion_version = "changed"
    with pytest.raises(IntegrityError), transaction.atomic():
        attempt.save(update_fields=["provider_conversion_version"])
    with pytest.raises(IntegrityError), transaction.atomic(), connection.cursor() as cursor:
        cursor.execute("UPDATE payments_paymentattempt SET provider_dispatch_amount = '0' WHERE id = %s", [attempt.pk])


@pytest.mark.django_db(transaction=True)
def test_runtime_role_needs_the_controlled_authorization_entry(payment):
    attempt, account = payment
    token = execution._claim(attempt.pk, 'default')
    role = sql.Identifier("payment_execution_test_" + uuid4().hex[:10])
    signature = "public.payments_authorize_emulator_send(uuid, uuid, bigint, text, text, text)"
    with connection.cursor() as cursor:
        cursor.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(role))
        try:
            cursor.execute(sql.SQL("GRANT SELECT, UPDATE ON payments_paymentattempt TO {}").format(role))
            cursor.execute(sql.SQL("SET ROLE {}").format(role))
            with pytest.raises(DatabaseError, match="authorization entry point"), transaction.atomic():
                cursor.execute(
                    "UPDATE payments_paymentattempt SET provider_dispatch_started_at = now() WHERE id = %s",
                    [attempt.pk],
                )
            with pytest.raises(DatabaseError, match="permission denied"), transaction.atomic():
                cursor.execute("SELECT " + signature.split("(")[0] + "(%s,%s,1,'0','USD','emulator-v1')", [attempt.pk, uuid4()])
            cursor.execute("RESET ROLE")
            cursor.execute(sql.SQL("GRANT EXECUTE ON FUNCTION " + signature + " TO {}").format(role))
            cursor.execute(sql.SQL("SET ROLE {}").format(role))
            cursor.execute(
                "SELECT public.payments_authorize_emulator_send(%s,%s,%s,%s,%s,%s)",
                [attempt.pk, token, account.pk, encode_amount(attempt.amount, attempt.currency),
                 attempt.currency, CONVERSION_VERSION],
            )
            assert cursor.fetchone() == (True,)
        finally:
            cursor.execute("RESET ROLE")
            cursor.execute(sql.SQL("DROP OWNED BY {}").format(role))
            cursor.execute(sql.SQL("DROP ROLE {}").format(role))


@pytest.mark.django_db(transaction=True)
def test_two_connections_cannot_issue_a_second_authorization(payment):
    attempt, _ = payment
    token = execution._claim(attempt.pk, "default")
    amount = encode_amount(attempt.amount, attempt.currency)

    def authorize():
        return execution._authorize(attempt, token, amount, "default")

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(_pg_call, authorize) for _ in range(2)]
        assert sorted(future.result(5) for future in futures) == [False, True]
    attempt.refresh_from_db()
    assert attempt.provider_dispatch_amount == amount


@pytest.mark.django_db(transaction=True)
def test_emulator_provider_id_uniqueness_is_account_scoped(payment, settings):
    first, account = payment
    same = _attempt(_create_order("emulator-same-account"))
    other = _attempt(_create_order("emulator-other-account"))
    execution.execute(first.pk)
    execution.execute(same.pk)
    settings.PAYMENT_EMULATOR_ACCOUNT = _account("merchant-b").merchant_account_key
    for attempt in (first, same):
        attempt.refresh_from_db()
        assert attempt.provider_account_ref_id == account.pk
    assert execution.execute(other.pk) == "EMULATOR_CAPTURED"
    other.refresh_from_db()
    assert other.provider_account_ref_id != account.pk
    # Existing assignments remain immutable. Exercise scoped uniqueness with new
    # authorized attempts whose IDs have not yet been set.
    other_new = _attempt(_create_order("emulator-duplicate-other"))
    token = execution._claim(other_new.pk, "default")
    assert execution._authorize(other_new, token, encode_amount(other_new.amount, other_new.currency), "default")
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        PaymentAttempt.objects.filter(pk=other_new.pk).update(provider_payment_id=" emu_" + "0" * 32)
    assert error.value.__cause__.diag.constraint_name == "payment_emulator_id_valid"
    assert PaymentAttempt.objects.filter(pk=other_new.pk).update(provider_payment_id=first.provider_payment_id) == 1

    same_new = _attempt(_create_order("emulator-duplicate-same"))
    settings.PAYMENT_EMULATOR_ACCOUNT = account.merchant_account_key
    token = execution._claim(same_new.pk, "default")
    assert execution._authorize(same_new, token, encode_amount(same_new.amount, same_new.currency), "default")
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        PaymentAttempt.objects.filter(pk=same_new.pk).update(provider_payment_id=first.provider_payment_id)
    assert error.value.__cause__.diag.constraint_name == "payment_attempt_account_payment_id"


@pytest.mark.django_db(transaction=True)
def test_revision_rejects_four_place_quote_before_writing(order, monkeypatch):
    calculate = quotes.quote_values

    def invalid(**kwargs):
        return {**calculate(**kwargs), "final_amount": Decimal("10.1201")}

    monkeypatch.setattr(quotes, "quote_values", invalid)
    with pytest.raises(quotes.QuoteUnavailable):
        revise_purchase(order.purchase_request_id, user_id=order.reservation.user_id, idempotency_key=uuid4())
    assert list(PurchaseRequest.objects.filter(reservation_id=order.reservation_id).values_list("pk", "status")) == [
        (order.purchase_request_id, PurchaseRequest.Status.CURRENT),
    ]


@pytest.mark.django_db(transaction=True)
def test_order_refuses_inexact_amount_before_insert(redis_db, settings, monkeypatch):
    settings.TICKET_PRICE_CURRENCY = "USD"
    _, buyer, purchase = open_checkout("emulator-amount-order")
    original = PurchaseRequest.from_db

    def inject_amount(db, fields, values):
        row = original(db, fields, values)
        if row.pk == purchase.pk and "final_amount" in fields:
            row.final_amount = Decimal("10.1201")
        return row

    monkeypatch.setattr(PurchaseRequest, "from_db", inject_amount)
    with pytest.raises(OrderError, match="ORDER_AMOUNT_INVALID"):
        create_order(purchase.pk, user_id=buyer.pk)
    assert not Order.objects.filter(purchase_request=purchase).exists()


@pytest.mark.django_db(transaction=True)
def test_database_requires_complete_and_exclusive_worker_leases(payment):
    attempt, _ = payment
    row = PaymentAttempt.objects.filter(pk=attempt.pk)
    for broken, constraint in [
        ({"dispatch_lease_until": Now()}, "payment_attempt_dispatch_lease"),
        ({"reconciliation_lease_token": uuid4()}, "payment_attempt_query_lease"),
        ({
            "dispatch_lease_token": uuid4(), "dispatch_lease_until": Now(),
            "reconciliation_lease_token": uuid4(), "reconciliation_lease_until": Now(),
        }, "payment_attempt_one_lease"),
    ]:
        with pytest.raises(IntegrityError) as error, transaction.atomic():
            row.update(**broken)
        assert error.value.__cause__.diag.constraint_name == constraint


@pytest.mark.django_db(transaction=True)
def test_actual_runtime_role_permissions(payment, runtime_role, runtime_worker, settings):
    attempt, account = payment
    worker, password, database = runtime_role
    args = connection.settings_dict
    with connect(
        dbname=database, user=worker, password=password, host=args["HOST"], port=args["PORT"], autocommit=True,
    ) as conn, conn.cursor() as cursor:
        cursor.execute("SELECT session_user, current_user")
        assert cursor.fetchone() == (worker, worker)
        for statement in (
            "CREATE TABLE public.payment_ddl_probe (id int)",
            "UPDATE payments_paymentdispatchgate SET enabled = TRUE",
            "UPDATE payments_paymentcaptureobservation SET observed_at = now()",
            "UPDATE payments_paymentattempt SET dispatch_lease_until = now()",
            "UPDATE payments_paymentattempt SET reconciliation_lease_token = NULL",
        ):
            with pytest.raises(PsycopgError) as denied:
                cursor.execute(statement)
            assert denied.value.sqlstate == "42501"
        with pytest.raises(PsycopgError) as denied:
            cursor.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(args["USER"])))
        assert denied.value.sqlstate == "42501"

    source = '''
import django
import sys
django.setup()
from django.db import DatabaseError
from django.utils import timezone
from payments.models import PaymentAttempt, PaymentCaptureObservation
a = PaymentAttempt.objects.get(pk=sys.argv[1])
checks = [
    lambda: PaymentAttempt.objects.filter(pk=a.pk).update(provider_account_ref_id=int(sys.argv[2])),
    lambda: PaymentAttempt.objects.filter(pk=a.pk).update(provider_dispatch_started_at=timezone.now()),
    lambda: a.save(update_fields=["provider_account_ref"]),
    lambda: PaymentAttempt.objects.filter(pk=a.pk).update(status="UNKNOWN"),
    lambda: PaymentAttempt.objects.filter(pk=a.pk).update(dispatch_lease_token=None),
    lambda: a.save(update_fields=["reconciliation_lease_until"]),
    lambda: PaymentCaptureObservation.objects.create(
        payment_attempt=a, provider_account_id=sys.argv[2], provider_collection_id="invalid",
        amount=a.amount, currency=a.currency, observed_at=timezone.now(),
    ),
]
for write in checks:
    try:
        write()
    except DatabaseError as error:
        assert error.__cause__.sqlstate == "42501"
    else:
        raise AssertionError("Protected write was accepted")
print("ORM, queryset and protected ledger writes denied")
'''
    result = subprocess.run(
        [sys.executable, "-c", source, str(attempt.pk), str(account.pk)],
        env={**os.environ, "POSTGRES_DB": database, "POSTGRES_USER": worker, "POSTGRES_PASSWORD": password},
        check=True, capture_output=True, text=True, timeout=10,
    )
    print(result.stdout)
    with runtime_worker() as (_, log):
        _wake_until(lambda: PaymentCaptureObservation.objects.filter(payment_attempt=attempt).exists(), "Runtime authorization")
        assert f"session_user={worker} current_user={worker}" in log.read_text()


@pytest.mark.django_db(transaction=True)
def test_lost_reply_auto_queries_original_account_and_records_one_observation(
    payment, simulator, runtime_worker, monkeypatch, settings, redis_db,
):
    attempt, account = payment
    ledger, _ = simulator
    capture = ledger.create
    query = ledger.query
    calls = []
    settings.PAYMENT_QUERY_RETRY_BASE_SECONDS = 1
    settings.PAYMENT_EXECUTION_REDELIVERY_SECONDS = 1

    def drop(terms):
        capture(terms)
        raise ConnectionAbortedError("synthetic reply lost after capture")

    def unstable(account, idempotency_key):
        calls.append((account, idempotency_key))
        if len(calls) == 1:
            return 503, None
        if len(calls) == 2:
            return 404, None
        return query(account, idempotency_key)

    monkeypatch.setattr(ledger, "create", drop)
    monkeypatch.setattr(ledger, "query", unstable)
    before = inventory_redis_snapshot(redis_db)
    with runtime_worker():
        _wake_scan()
        _wait(lambda: PaymentAttempt.objects.filter(pk=attempt.pk, status="UNKNOWN",
              next_reconcile_at__isnull=False).exists(), "UNKNOWN was not scheduled")
    _account("merchant-b")
    with runtime_worker(merchant="merchant-b"):
        _wake_until(lambda: PaymentAttempt.objects.filter(pk=attempt.pk, status="PENDING").exists(), "Auto query")
        _wake_scan()
        _wake_scan()
    attempt.refresh_from_db()
    observation = PaymentCaptureObservation.objects.get(payment_attempt=attempt)
    assert calls == [(account.merchant_account_key, str(attempt.pk))] * 3
    assert attempt.provider_account_ref_id == observation.provider_account_id == account.pk
    assert observation.provider_collection_id == attempt.provider_payment_id
    assert (observation.amount, observation.currency) == (attempt.amount, attempt.currency)
    assert attempt.dispatch_attempts == 1 and attempt.reconciliation_attempts == 3
    assert attempt.next_reconcile_at is None and attempt.last_reconciled_at is not None
    assert _capture_count(ledger) == PaymentCaptureObservation.objects.count() == PaymentAttempt.objects.count() == 1
    attempt.order.refresh_from_db()
    attempt.reservation.refresh_from_db()
    assert attempt.order.status == OrderStatus.PENDING_PAYMENT and attempt.order.paid_at is None
    assert attempt.reservation.status == Reservation.Status.HELD
    assert inventory_redis_snapshot(redis_db) == before


@pytest.mark.django_db(transaction=True)
def test_real_worker_exits_after_capture_and_redelivery_recovers_uuid(
    payment, simulator, runtime_worker, monkeypatch, settings, redis_db,
):
    attempt, account = payment
    ledger, _ = simulator
    capture = ledger.create
    calls = []
    settings.PAYMENT_EXECUTION_REDELIVERY_SECONDS = 1

    def drop(terms):
        calls.append(terms.idempotency_key)
        capture(terms)
        raise ConnectionAbortedError("capture committed with no reply")

    monkeypatch.setattr(ledger, "create", drop)
    before = inventory_redis_snapshot(redis_db)
    with runtime_worker("before_result") as (worker, _):
        _wake_scan()
        _wait(lambda: worker.poll() is not None, "Worker did not exit at the injected boundary")
        assert worker.returncode == 73
    attempt.refresh_from_db()
    old = attempt.dispatch_lease_token
    assert old and attempt.provider_dispatch_started_at is not None and _capture_count(ledger) == 1
    assert not PaymentCaptureObservation.objects.filter(payment_attempt=attempt).exists()
    _expire_lease(attempt)
    with runtime_worker(merchant="merchant-b"):
        _wake_until(lambda: PaymentAttempt.objects.filter(pk=attempt.pk, status="PENDING").exists(), "Replacement Worker")
    assert execution._finish(attempt.pk, old, "default", outcome="EMULATOR_UNCERTAIN") == "stale"
    attempt.refresh_from_db()
    assert calls == [str(attempt.pk)] and _capture_count(ledger) == 1
    assert attempt.provider_account_ref_id == account.pk
    assert PaymentCaptureObservation.objects.filter(payment_attempt=attempt, provider_account=account).count() == 1
    assert attempt.order.status == OrderStatus.PENDING_PAYMENT
    assert attempt.reservation.status == Reservation.Status.HELD
    assert inventory_redis_snapshot(redis_db) == before


@pytest.mark.django_db(transaction=True)
def test_published_without_worker_claim_is_republished_once_concurrently(payment, settings):
    from payments.models import PaymentDispatchOutbox

    attempt, _ = payment
    settings.PAYMENT_OUTBOX_DISPATCH_ENABLED = True
    assert dispatcher.dispatch_payment_outbox()["published"] == 1
    _due_outbox(attempt)
    assert sorted(result["published"] for result in _race(dispatcher.dispatch_payment_outbox)) == [0, 1]
    ob = PaymentDispatchOutbox.objects.get(payment_attempt=attempt)
    assert ob.publish_attempts == 2 and ob.status == "PUBLISHED"
    assert PaymentAttempt.objects.count() == 1


@pytest.mark.django_db(transaction=True)
def test_expired_query_lease_has_one_concurrent_successor(payment, simulator):
    attempt, _ = payment
    token = execution._claim(attempt.pk, "default")
    assert execution._authorize(attempt, token, encode_amount(attempt.amount, attempt.currency), "default")
    _expire_lease(attempt)
    old_query = execution._claim(attempt.pk, "default")
    assert old_query and old_query != token
    _expire_lease(attempt)
    next_tokens = _race(lambda: execution._claim(attempt.pk, "default"))
    new, = [t for t in next_tokens if t]
    assert new not in (token, old_query)
    assert execution._finish(attempt.pk, old_query, "default", outcome="EMULATOR_UNCERTAIN") == "stale"
    attempt.refresh_from_db()
    assert attempt.reconciliation_lease_token == new and attempt.dispatch_lease_token is None
    assert attempt.reconciliation_attempts == 2


def _exit_in_subprocess(source, *args, **settings):
    result = subprocess.run(
        [sys.executable, "-c", "import os, sys, django; django.setup()\n" + source, *map(str, args)],
        env={**os.environ, "POSTGRES_DB": connection.settings_dict["NAME"], **settings},
        timeout=12,
    )
    assert result.returncode == 73


@pytest.mark.django_db(transaction=True)
def test_exit_before_outbox_commit_rolls_back_both_rows(order):
    from payments.models import PaymentDispatchOutbox

    _exit_in_subprocess('''
from django.db import transaction
from payments.services import create_payment_attempt_with_outbox
with transaction.atomic():
    create_payment_attempt_with_outbox(order_id=sys.argv[1], attempt_number=1, provider="eventflow-emulator")
    os._exit(73)
''', order.pk)
    assert not PaymentAttempt.objects.exists() and not PaymentDispatchOutbox.objects.exists()
    attempt = _attempt(order)
    assert PaymentDispatchOutbox.objects.get(payment_attempt=attempt)


@pytest.mark.django_db(transaction=True)
def test_publish_process_exit_and_broker_loss_reach_restarted_runtime_worker(
    payment, simulator, runtime_worker, settings,
):
    from payments.models import PaymentDispatchOutbox

    attempt, _ = payment
    with Redis.from_url(settings.CELERY_BROKER_URL) as broker:
        broker.delete(dispatcher.PAYMENT_EXECUTION_QUEUE)
        _exit_in_subprocess('''
from payments import dispatcher
dispatcher._mark_published = lambda *args: os._exit(73)
dispatcher.dispatch_payment_outbox()
''', PAYMENT_OUTBOX_DISPATCH_ENABLED="1", PAYMENT_EMULATOR_ENABLED="1")
        outbox = PaymentDispatchOutbox.objects.get(payment_attempt=attempt)
        assert outbox.status == "PUBLISHING" and broker.llen(dispatcher.PAYMENT_EXECUTION_QUEUE) == 1
        broker.delete(dispatcher.PAYMENT_EXECUTION_QUEUE)
    PaymentDispatchOutbox.objects.filter(pk=outbox.pk).update(
        publish_lease_until=Now() - timedelta(seconds=1),
    )
    settings.PAYMENT_OUTBOX_DISPATCH_ENABLED = True
    assert dispatcher.dispatch_payment_outbox()["published"] == 1
    with Redis.from_url(settings.CELERY_BROKER_URL) as broker:
        assert broker.llen(dispatcher.PAYMENT_EXECUTION_QUEUE) == 1
        broker.delete(dispatcher.PAYMENT_EXECUTION_QUEUE)  # confirmed publication, no delivery claim
    _due_outbox(attempt)
    with runtime_worker():
        _wake_until(lambda: PaymentAttempt.objects.filter(pk=attempt.pk, status="PENDING").exists(), "Lost delivery recovery")
    outbox.refresh_from_db()
    assert outbox.publish_attempts == 3
    assert PaymentAttempt.objects.count() == _capture_count(simulator[0]) == 1


@pytest.mark.django_db(transaction=True)
def test_worker_exit_during_query_leaves_recoverable_query_lease(
    payment, simulator, runtime_worker, monkeypatch, settings,
):
    attempt, _ = payment
    ledger, _ = simulator
    create = ledger.create

    def lost(terms):
        create(terms)
        raise ConnectionAbortedError("synthetic lost reply")

    monkeypatch.setattr(ledger, "create", lost)
    with runtime_worker():
        _wake_scan()
        _wait(lambda: PaymentAttempt.objects.filter(pk=attempt.pk, status="UNKNOWN").exists(), "UNKNOWN")
    _expire_lease(attempt)
    _due_outbox(attempt)
    with runtime_worker("before_result") as (worker, _):
        _wake_scan()
        _wait(lambda: worker.poll() is not None, "Query-process exit")
        assert worker.returncode == 73
    attempt.refresh_from_db()
    stale = attempt.reconciliation_lease_token
    assert stale and attempt.dispatch_lease_token is None
    _expire_lease(attempt)
    _due_outbox(attempt)
    with runtime_worker():
        _wake_until(lambda: PaymentAttempt.objects.filter(pk=attempt.pk, status="PENDING").exists(), "Query recovery")
    assert execution._finish(attempt.pk, stale, "default", outcome="EMULATOR_UNCERTAIN") == "stale"
    assert _capture_count(ledger) == PaymentCaptureObservation.objects.count() == 1


@pytest.mark.django_db(transaction=True)
def test_query_socket_timeout_keeps_next_reconcile_durable(payment, simulator, monkeypatch, settings):
    attempt, account = payment
    ledger, _ = simulator
    token = execution._claim(attempt.pk, "default")
    assert execution._authorize(attempt, token, encode_amount(attempt.amount, attempt.currency), "default")
    _expire_lease(attempt)
    settings.PAYMENT_EMULATOR_TIMEOUT_SECONDS = 0.25
    queried = Event()
    finish = Event()

    def stall(account_key, idempotency_key):
        assert account_key == account.merchant_account_key and idempotency_key == str(attempt.pk)
        queried.set()
        finish.wait(5)
        return 404, None

    monkeypatch.setattr(ledger, "query", lambda **body: stall(body["account"], body["idempotency_key"]))
    try:
        assert execution.execute(attempt.pk) == "EMULATOR_UNCERTAIN"
        assert queried.wait(2)
    finally:
        finish.set()
    attempt.refresh_from_db()
    assert attempt.status == "UNKNOWN" and attempt.reconciliation_attempts == 1
    assert attempt.next_reconcile_at > attempt.last_reconciled_at
    assert attempt.reconciliation_lease_token is None and _capture_count(ledger) == 0


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("expire_inventory", [False, True])
def test_worker_closes_never_authorized_attempt_at_cutoff(
    payment, simulator, runtime_worker, redis_db, expire_inventory,
):
    attempt, _ = payment
    execution.set_dispatch_gate(False)
    # Closing the gate itself cannot tell us that this attempt lost eligibility.
    assert execution.execute(attempt.pk) == "not_authorized"
    attempt.refresh_from_db()
    assert attempt.status == "DISPATCHING" and not attempt.provider_dispatch_started_at

    if expire_inventory:
        make_due(inventory.Inventory(attempt.reservation.ticket_type_id), attempt.order, redis_db)
        assert expire_reservation(attempt.reservation_id) == "EXPIRED"
        attempt.order.refresh_from_db()
        assert attempt.order.status == OrderStatus.RECONCILING
    else:
        Order.objects.filter(pk=attempt.order_id).update(
            created_at=Now() - timedelta(minutes=2), expires_at=Now() - timedelta(minutes=1),
        )
    before = inventory_redis_snapshot(redis_db)
    with runtime_worker() as (_, log):
        _wake_until(lambda: PaymentAttempt.objects.filter(pk=attempt.pk, status="FAILED").exists(), "Unsent cutoff")
        _wait(lambda: "LOCAL_NOT_SENT_DEADLINE" in log.read_text(), "Worker cutoff result")
    attempt.refresh_from_db()
    assert attempt.failure_code == "LOCAL_NOT_SENT_DEADLINE"
    assert attempt.failed_at and attempt.provider_dispatch_started_at is None
    assert attempt.order.status == (OrderStatus.EXPIRED if expire_inventory else OrderStatus.PENDING_PAYMENT)
    assert attempt.reservation.status == (Reservation.Status.EXPIRED if expire_inventory else Reservation.Status.HELD)
    assert _capture_count(simulator[0]) == 0
    assert inventory_redis_snapshot(redis_db) == before


@pytest.mark.django_db(transaction=True)
def test_cutoff_does_not_close_attempt_with_prior_authorization(payment):
    attempt, _ = payment
    token = execution._claim(attempt.pk, "default")
    assert execution._authorize(attempt, token, encode_amount(attempt.amount, attempt.currency), "default")
    Order.objects.filter(pk=attempt.order_id).update(
        created_at=Now() - timedelta(minutes=2), expires_at=Now() - timedelta(minutes=1),
    )
    _expire_lease(attempt)
    query_token = execution._claim(attempt.pk, "default")
    assert query_token and not execution._close_unsent(attempt.pk, query_token, "default")
    attempt.refresh_from_db()
    assert attempt.status == "DISPATCHING" and attempt.provider_dispatch_started_at


@pytest.mark.django_db(transaction=True)
def test_restarted_worker_uses_saved_late_observation_without_provider_query(
    payment, simulator, runtime_worker, monkeypatch, redis_db,
):
    attempt, account = payment
    ledger, client = simulator
    old = execution._claim(attempt.pk, "default")
    assert execution._authorize(attempt, old, encode_amount(attempt.amount, attempt.currency), "default")
    attempt.refresh_from_db()
    captured = client.create_payment(execution._terms(attempt))
    _expire_lease(attempt)
    successor = execution._claim(attempt.pk, "default")
    assert successor and successor != old
    assert execution._finish(attempt.pk, old, "default", observed_id=captured) == "stale"
    observation = PaymentCaptureObservation.objects.get(payment_attempt=attempt)
    attempt.refresh_from_db()
    assert attempt.status != "PENDING" and attempt.reconciliation_lease_token == successor
    _expire_lease(attempt)

    queries = []

    def missing(**body):
        queries.append(body)
        return 503, None

    monkeypatch.setattr(ledger, "query", missing)
    _account("merchant-b")
    before = inventory_redis_snapshot(redis_db)
    with runtime_worker(merchant="merchant-b") as (_, log):
        _wake_until(lambda: PaymentAttempt.objects.filter(pk=attempt.pk, status="PENDING").exists(), "Saved observation")
        _wait(lambda: "EMULATOR_CAPTURED" in log.read_text(), "Worker observation result")
    assert execution._finish(attempt.pk, old, "default", outcome="EMULATOR_UNCERTAIN") == "stale"
    attempt.refresh_from_db()
    assert attempt.provider_account_ref_id == observation.provider_account_id == account.pk
    assert attempt.provider_payment_id == observation.provider_collection_id == captured
    assert PaymentCaptureObservation.objects.count() == _capture_count(ledger) == 1
    assert not queries
    assert attempt.order.status == OrderStatus.PENDING_PAYMENT and attempt.reservation.status == Reservation.Status.HELD
    assert inventory_redis_snapshot(redis_db) == before


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(("table", "grant", "revoke"), [
    ("payments_paymentprovideraccount", "UPDATE (merchant_account_key)", "UPDATE (merchant_account_key)"),
    ("payments_paymentdispatchgate", "UPDATE", "UPDATE"),
    ("payments_paymentcaptureobservation", "INSERT (provider_collection_id)", "INSERT (provider_collection_id)"),
    ("payments_paymentdispatchoutbox", "UPDATE (payment_attempt_id)", "UPDATE (payment_attempt_id)"),
    ("orders_order", "UPDATE (status)", "UPDATE (status)"),
])
def test_worker_refuses_start_with_excess_effective_privileges(runtime_role, runtime_worker, table, grant, revoke):
    worker, _, _ = runtime_role
    # Table-level PUBLIC grants must count even when the login has no explicit grant.
    grantee = sql.SQL("PUBLIC") if table == "payments_paymentdispatchgate" else sql.Identifier(worker)
    grant_sql = sql.SQL(f"GRANT {grant} ON {{}} TO {{}}").format(sql.Identifier(table), grantee)
    revoke_sql = sql.SQL(f"REVOKE {revoke} ON {{}} FROM {{}}").format(sql.Identifier(table), grantee)
    with connection.cursor() as cursor:
        cursor.execute(grant_sql)
    try:
        with runtime_worker(rejected=f"forbidden effective privileges on {table}"):
            pass
    finally:
        with connection.cursor() as cursor:
            cursor.execute(revoke_sql)


@pytest.mark.django_db(transaction=True)
def test_worker_refuses_start_if_runtime_owns_provider_account(runtime_role, runtime_worker):
    worker, _, _ = runtime_role
    with connection.cursor() as cursor:
        cursor.execute(sql.SQL("ALTER TABLE payments_paymentprovideraccount OWNER TO {}").format(sql.Identifier(worker)))
    try:
        with runtime_worker(rejected="protected table ownership"):
            pass
    finally:
        with connection.cursor() as cursor:
            cursor.execute(sql.SQL("ALTER TABLE payments_paymentprovideraccount OWNER TO {}").format(
                sql.Identifier(connection.settings_dict["USER"]),
            ))


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("lose_reply", [False, True])
def test_worker_handles_verified_deadline_nonacceptance(
    payment, simulator, runtime_worker, redis_db, monkeypatch, lose_reply,
):
    attempt, account = payment
    ledger, _ = simulator
    original_create = ledger.create
    original_query = ledger.query
    sent, queried = [], []

    def create(terms):
        sent.append(terms)
        assert (terms.account, terms.idempotency_key) == (account.merchant_account_key, str(attempt.pk))
        # Advance only the emulator clock to the exact acceptance cutoff.
        ledger.clock = lambda: datetime.fromisoformat(terms.acceptance_deadline)
        result = original_create(terms)
        assert result[0] == 410
        if lose_reply:
            raise ConnectionAbortedError("synthetic nonacceptance reply lost")
        return result

    def query(account, idempotency_key):
        queried.append((account, idempotency_key))
        return original_query(account, idempotency_key)

    monkeypatch.setattr(ledger, "create", create)
    monkeypatch.setattr(ledger, "query", query)
    before = inventory_redis_snapshot(redis_db)
    target = "UNKNOWN" if lose_reply else "FAILED"
    with runtime_worker() as (_, log):
        _wake_until(lambda: PaymentAttempt.objects.filter(pk=attempt.pk, status=target).exists(), target)
        outcome = "EMULATOR_UNCERTAIN" if lose_reply else "EMULATOR_NOT_ACCEPTED_DEADLINE"
        _wait(lambda: outcome in log.read_text(), "Worker result")
    if lose_reply:
        _account("merchant-b")
        _expire_lease(attempt)
        _due_outbox(attempt)
        with runtime_worker(merchant="merchant-b"):
            _wake_until(lambda: PaymentAttempt.objects.filter(pk=attempt.pk, status="FAILED").exists(), "410 from query")

    attempt.refresh_from_db()
    assert queried == ([(account.merchant_account_key, str(attempt.pk))] if lose_reply else [])
    assert len(sent) == 1
    assert attempt.status == "FAILED" and attempt.failure_code == "EMULATOR_NOT_ACCEPTED_DEADLINE"
    assert attempt.provider_account_ref_id == account.pk and attempt.provider_dispatch_started_at is not None
    assert attempt.failed_at is not None and attempt.provider_payment_id is None and attempt.next_reconcile_at is None
    assert attempt.reconciliation_lease_token is None and attempt.dispatch_lease_token is None
    assert bool(attempt.last_reconciled_at) == lose_reply
    assert PaymentAttempt.objects.count() == 1 and not PaymentCaptureObservation.objects.exists()
    assert _capture_count(ledger) == 0
    assert attempt.order.status == OrderStatus.PENDING_PAYMENT and attempt.order.paid_at is None
    assert attempt.reservation.status == Reservation.Status.HELD
    assert inventory_redis_snapshot(redis_db) == before


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("response", ["409", "410-without-proof", "410-wrong-key", "410-early"])
def test_worker_keeps_uncertain_rejections_scheduled(
    payment, simulator, runtime_worker, redis_db, monkeypatch, response,
):
    attempt, account = payment
    ledger, _ = simulator
    calls = []

    def create(terms):
        calls.append(terms)
        if response == "409":
            return 409, None
        if response == "410-without-proof":
            return 410, None
        terms_data = vars(terms).copy()
        decided_at = datetime.fromisoformat(terms.acceptance_deadline)
        if response == "410-wrong-key":
            terms_data["idempotency_key"] = str(uuid4())
        if response == "410-early":
            decided_at -= timedelta(microseconds=1)
        return 410, {"status": "NOT_ACCEPTED_DEADLINE", "terms": terms_data, "decided_at": decided_at.isoformat()}

    monkeypatch.setattr(ledger, "create", create)
    before = inventory_redis_snapshot(redis_db)
    with runtime_worker():
        _wake_until(lambda: PaymentAttempt.objects.filter(pk=attempt.pk, status="UNKNOWN").exists(), "Uncertain result")
    attempt.refresh_from_db()
    assert [(terms.account, terms.idempotency_key) for terms in calls] == [(account.merchant_account_key, str(attempt.pk))]
    assert attempt.next_reconcile_at is not None and attempt.failed_at is None
    assert _capture_count(ledger) == 0 and not PaymentCaptureObservation.objects.exists()
    assert attempt.order.paid_at is None and attempt.reservation.status == Reservation.Status.HELD
    assert inventory_redis_snapshot(redis_db) == before


@pytest.mark.django_db(transaction=True)
def test_terminal_nonacceptance_respects_token_and_existing_capture_observation(payment):
    attempt, _ = payment
    token = execution._claim(attempt.pk, "default")
    assert execution._authorize(attempt, token, encode_amount(attempt.amount, attempt.currency), "default")
    attempt.refresh_from_db()
    decided_at = attempt.provider_acceptance_deadline
    _expire_lease(attempt)
    replacement = execution._claim(attempt.pk, "default")
    assert replacement and replacement != token
    assert not execution._confirm_not_accepted(attempt.pk, token, decided_at, "default")
    captured_id = "emu_" + uuid4().hex
    assert execution._finish(attempt.pk, token, "default", observed_id=captured_id) == "stale"
    assert not execution._confirm_not_accepted(attempt.pk, replacement, decided_at, "default")
    assert execution._finish(attempt.pk, replacement, "default", observed_id=captured_id) == "EMULATOR_CAPTURED"
    attempt.refresh_from_db()
    assert attempt.status == "PENDING" and attempt.provider_payment_id == captured_id



@pytest.mark.django_db(transaction=True)
def test_worker_refuses_grantable_outbox_columns(runtime_role, runtime_worker):
    worker, _, _ = runtime_role
    with connection.cursor() as cursor:
        cursor.execute(sql.SQL(
            "GRANT UPDATE (published_at) ON payments_paymentdispatchoutbox TO {} WITH GRANT OPTION"
        ).format(sql.Identifier(worker)))
    with runtime_worker(rejected="forbidden effective privileges on payments_paymentdispatchoutbox"):
        pass


@pytest.mark.django_db(transaction=True)
def test_worker_refuses_create_in_another_application_schema(runtime_role, runtime_worker):
    worker, _, _ = runtime_role
    schema = sql.Identifier("payment_metadata_fixture")
    with connection.cursor() as cursor:
        cursor.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        cursor.execute(sql.SQL("GRANT CREATE ON SCHEMA {} TO {}").format(schema, sql.Identifier(worker)))
    try:
        with runtime_worker(rejected="DDL rights"):
            pass
    finally:
        with connection.cursor() as cursor:
            cursor.execute(sql.SQL("DROP SCHEMA {}").format(schema))


@pytest.mark.parametrize("attribute", ["search_path", "execute"])
@pytest.mark.django_db(transaction=True)
def test_worker_refuses_controlled_function_metadata_drift(runtime_role, runtime_worker, attribute):
    worker, _, _ = runtime_role
    signature = sql.SQL("public.payments_confirm_emulator_not_accepted(uuid, uuid, timestamptz)")
    with connection.cursor() as cursor:
        if attribute == "search_path":
            cursor.execute(sql.SQL("ALTER FUNCTION {} SET search_path TO pg_catalog").format(signature))
        else:
            cursor.execute(sql.SQL("GRANT EXECUTE ON FUNCTION {} TO {} WITH GRANT OPTION").format(
                signature, sql.Identifier(worker),
            ))
    try:
        with runtime_worker(rejected="unexpected execution or search_path metadata"):
            pass
    finally:
        if attribute == "search_path":
            with connection.cursor() as cursor:
                cursor.execute(sql.SQL("ALTER FUNCTION {} SET search_path TO pg_catalog, pg_temp").format(signature))


@pytest.mark.django_db(transaction=True)
def test_disabled_worker_does_not_subscribe_to_payment_queue(payment, runtime_worker, settings):
    attempt, _ = payment
    queue = dispatcher.PAYMENT_EXECUTION_QUEUE
    with Redis.from_url(settings.CELERY_BROKER_URL) as broker:
        app.send_task(dispatcher.PAYMENT_EXECUTION_TASK, args=[str(attempt.pk)], queue=queue)
        assert broker.llen(queue) == 1
        with runtime_worker(enabled=False, rejected="Payment execution queue requires PAYMENT_EMULATOR_ENABLED"):
            pass
        assert broker.llen(queue) == 1

        hostname = "unrelated-test@" + uuid4().hex
        with runtime_worker(enabled=False, queue="celery", hostname=hostname) as (_, log):
            reply = app.control.add_consumer(queue, destination=[hostname], reply=True, timeout=5)
            assert reply and hostname in reply[0]
            _wait(lambda: "Payment queue subscription refused" in log.read_text(), "Payment subscription decision")
            active = app.control.inspect(destination=[hostname], timeout=5).active_queues()
            assert {entry["name"] for entry in active[hostname]} == {"celery"}
            assert broker.llen(queue) == 1
        broker.delete(queue)
    attempt.refresh_from_db()
    assert attempt.dispatch_attempts == 0 and attempt.provider_dispatch_started_at is None
