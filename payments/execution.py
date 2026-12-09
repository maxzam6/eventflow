from datetime import timedelta
from random import uniform

from django.conf import settings
from django.db import connections, transaction
from django.db.models import Q
from django.db.models.functions import Now

from inventory.coordination import InventoryPaused, inventory_transaction
from inventory.services import InventoryUnavailable
from inventory.models import M2_PROTOCOL, Reservation
from payments.models import (
    PaymentAttempt, PaymentAttemptStatus as Status, PaymentCaptureObservation, PaymentDispatchGate, PaymentProviderAccount,
    unresolved_capture,
)
from payments.provider_emulator import (
    ACCOUNT_PATTERN, CONVERSION_VERSION, ENVIRONMENT, PROVIDER, EmulatorClient,
    ProviderNotAccepted, ProviderRequestRejected, ProviderUncertain, SendTerms, encode_amount,
)
from purchases.services import PurchaseError, _verify_live_hold


def set_dispatch_gate(enabled, *, using="default"):
    if enabled and not settings.PAYMENT_EMULATOR_ENABLED:
        raise ValueError("Enable the local emulator explicitly before opening the database gate")
    with transaction.atomic(using=using, durable=True):
        PaymentDispatchGate.objects.using(using).update_or_create(pk=1, defaults={"enabled": enabled})


def _attempts(using):
    return PaymentAttempt.objects.using(using).filter(provider=PROVIDER)


def _dispatchable(attempts):
    return attempts.filter(
        Q(status=Status.DISPATCHING) | Q(status=Status.UNKNOWN, provider_dispatch_started_at__isnull=False),
    )


def _claim(attempt_id, using):
    with connections[using].cursor() as cursor:
        cursor.execute(
            "SELECT public.payments_claim_emulator_execution(%s, %s)",
            [attempt_id, settings.PAYMENT_EXECUTION_LEASE_SECONDS],
        )
        return cursor.fetchone()[0]


def _close_unsent(attempt_id, token, using):
    with inventory_transaction(using=using, require_open=False, durable=True):
        with connections[using].cursor() as cursor:
            cursor.execute("SELECT public.payments_close_unsent_emulator_attempt(%s, %s)", [attempt_id, token])
            return cursor.fetchone()[0]


def _owned(attempt_id, token, using):
    return _dispatchable(_attempts(using)).filter(pk=attempt_id).filter(
        Q(dispatch_lease_token=token) | Q(reconciliation_lease_token=token),
    )


def _owned_current(attempt_id, token, using):
    return _owned(attempt_id, token, using).filter(
        Q(dispatch_lease_token=token, dispatch_lease_until__gt=Now())
        | Q(reconciliation_lease_token=token, reconciliation_lease_until__gt=Now()),
    )


def _query_delay(attempts):
    base = settings.PAYMENT_QUERY_RETRY_BASE_SECONDS
    maximum = settings.PAYMENT_QUERY_RETRY_MAX_SECONDS
    delay = min(base * 2 ** min(attempts, maximum.bit_length()), maximum)
    return timedelta(seconds=uniform(delay / 2, delay))


def _authorize(attempt, token, amount, using):
    with inventory_transaction(using=using, durable=True):
        with connections[using].cursor() as cursor:
            cursor.execute("SELECT public.payments_lock_emulator_hold(%s)", [attempt.pk])
            if not cursor.fetchone()[0]:
                return False
        reservation = Reservation.objects.using(using).get(pk=attempt.reservation_id)
        current = _owned_current(attempt.pk, token, using).first()
        if current is None or current.provider_dispatch_started_at is not None:
            return False
        if unresolved_capture(reservation.pk, using, exclude_attempt=current.pk):
            return False
        account = current.provider_account_ref
        if account is None:
            account = PaymentProviderAccount.objects.using(using).filter(
                provider=PROVIDER, environment=ENVIRONMENT, merchant_account_key=settings.PAYMENT_EMULATOR_ACCOUNT,
            ).first()
        if account is None or account.environment != ENVIRONMENT or not ACCOUNT_PATTERN.fullmatch(account.merchant_account_key):
            return False
        _verify_live_hold(reservation)
        with connections[using].cursor() as cursor:
            cursor.execute(
                "SELECT public.payments_authorize_emulator_send(%s, %s, %s, %s, %s, %s)",
                [current.pk, token, account.pk, amount, current.currency, CONVERSION_VERSION],
            )
            return cursor.fetchone()[0]


def _finish(attempt_id, token, using, *, observed_id=None, outcome="not_authorized"):
    with inventory_transaction(using=using, require_open=False, durable=True):
        with connections[using].cursor() as cursor:
            if observed_id is not None:
                cursor.execute("SELECT public.payments_lock_emulator_hold(%s)", [attempt_id])
                if not cursor.fetchone()[0]:
                    return "EMULATOR_ID_MISMATCH"
                # Verified facts survive a stale lease, while the finish
                # function checks the current owner separately.
                cursor.execute("SELECT public.payments_observe_emulator_capture(%s, %s)", [attempt_id, observed_id])
                outcome = "EMULATOR_CAPTURED" if cursor.fetchone()[0] else "EMULATOR_ID_MISMATCH"
            attempts = _attempts(using).filter(pk=attempt_id).values_list("reconciliation_attempts", flat=True).first()
            delay = _query_delay(attempts).total_seconds() if attempts is not None and outcome in (
                "EMULATOR_UNCERTAIN", "EMULATOR_ID_MISMATCH",
            ) else None
            cursor.execute(
                "SELECT public.payments_finish_emulator_execution(%s, %s, %s, %s, %s)",
                [attempt_id, token, outcome, observed_id, delay],
            )
            return outcome if cursor.fetchone()[0] else "stale"


def _confirm_not_accepted(attempt_id, token, decided_at, using):
    with inventory_transaction(using=using, require_open=False, durable=True):
        with connections[using].cursor() as cursor:
            cursor.execute(
                "SELECT public.payments_confirm_emulator_not_accepted(%s, %s, %s)",
                [attempt_id, token, decided_at],
            )
            return cursor.fetchone()[0]


def _terms(attempt):
    return SendTerms(
        attempt.provider_account_ref.merchant_account_key,
        str(attempt.pk),
        attempt.provider_dispatch_amount,
        attempt.provider_dispatch_currency,
        attempt.provider_conversion_version,
        attempt.provider_acceptance_deadline.isoformat(),
    )


def _record_capture(attempt, token, observed_id, using):
    if attempt.payment_protocol != M2_PROTOCOL:
        return _finish(attempt.pk, token, using, observed_id=observed_id)
    from payments.m2 import record_capture

    return record_capture(attempt.pk, observed_id, using=using)


def execute(attempt_id, *, using="default"):
    if not settings.PAYMENT_EMULATOR_ENABLED:
        return "disabled"
    if not 0 < settings.PAYMENT_EMULATOR_TIMEOUT_SECONDS < settings.PAYMENT_EXECUTION_LEASE_SECONDS:
        raise ValueError("Payment execution lease must exceed the emulator timeout")
    if not 0 < settings.PAYMENT_QUERY_RETRY_BASE_SECONDS <= settings.PAYMENT_QUERY_RETRY_MAX_SECONDS:
        raise ValueError("Query retry delays must be positive with the cap at least the base delay")
    if not connections[using].get_autocommit():
        raise RuntimeError("Payment execution requires an autocommit connection")
    client = EmulatorClient(settings.PAYMENT_EMULATOR_PORT, settings.PAYMENT_EMULATOR_TIMEOUT_SECONDS)
    if _attempts(using).filter(pk=attempt_id, payment_protocol=M2_PROTOCOL).exists():
        from inventory.m2 import runtime_gate
        from payments.models import PaymentCaptureConflict

        runtime_gate(using, role="payment")
        if (PaymentCaptureConflict.objects.using(using).filter(payment_attempt_id=attempt_id).exists()
                or PaymentCaptureObservation.objects.using(using).filter(payment_attempt_id=attempt_id).exists()):
            return "M2_CAPTURE_QUEUED"
    token = _claim(attempt_id, using)
    if token is None:
        return "not_claimed"

    attempt = _attempts(using).get(pk=attempt_id)
    first_send = attempt.provider_dispatch_started_at is None
    if first_send:
        if _close_unsent(attempt_id, token, using):
            return "LOCAL_NOT_SENT_DEADLINE"
        try:
            amount = encode_amount(attempt.amount, attempt.currency)
        except ValueError:
            # This branch has a fresh lease and no previous authorization.
            return _finish(attempt_id, token, using, outcome="LOCAL_NOT_SENT_AMOUNT")
        try:
            authorized = _authorize(attempt, token, amount, using)
        except (InventoryPaused, InventoryUnavailable, PurchaseError):
            authorized = False
        if not authorized:
            if _close_unsent(attempt_id, token, using):
                return "LOCAL_NOT_SENT_DEADLINE"
            return _finish(attempt_id, token, using)

    # Autocommit reread after authorization. No database transaction or inventory lock
    # spans create/query. Once permission may have been used, replays only query.
    attempt = _owned_current(attempt_id, token, using).select_related("provider_account_ref").first()
    if attempt is None:
        return "stale"
    if not first_send:
        captured_id = PaymentCaptureObservation.objects.using(using).filter(
            payment_attempt_id=attempt.pk, provider_account_id=attempt.provider_account_ref_id,
            amount=attempt.amount, currency=attempt.currency,
        ).values_list("provider_collection_id", flat=True).first()
        if captured_id is not None:
            return _finish(attempt_id, token, using, observed_id=captured_id)

    terms = _terms(attempt)
    try:
        provider_id = client.create_payment(terms) if first_send else client.query_payment(terms)
    except ProviderNotAccepted as result:
        if _confirm_not_accepted(attempt_id, token, result.decided_at, using):
            return "EMULATOR_NOT_ACCEPTED_DEADLINE"
        provider_id = None
    except (ProviderUncertain, ProviderRequestRejected):
        provider_id = None
    if provider_id is None:
        return _finish(attempt_id, token, using, outcome="EMULATOR_UNCERTAIN")
    return _record_capture(attempt, token, provider_id, using)
