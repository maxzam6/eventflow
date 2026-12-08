import logging

from celery import shared_task
from django.conf import settings
from django.db import connection

from payments.dispatcher import PAYMENT_EXECUTION_TASK, dispatch_payment_outbox
from payments.execution import execute


logger = logging.getLogger(__name__)


def _require_payment_worker_role():
    expected = settings.PAYMENT_WORKER_DB_ROLE
    if not expected:
        raise RuntimeError("Configure PAYMENT_WORKER_DB_ROLE for the Emulator worker")
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT session_user, current_user, "
            "rolsuper OR rolcreatedb OR rolcreaterole OR rolbypassrls OR rolreplication, "
            "EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid), "
            "EXISTS (SELECT 1 FROM pg_catalog.pg_class t WHERE t.relowner = r.oid AND t.oid = ANY "
            "(ARRAY['public.payments_paymentattempt'::regclass, 'public.payments_paymentdispatchgate'::regclass, "
            "'public.payments_paymentdispatchoutbox'::regclass, 'public.payments_paymentcaptureobservation'::regclass])) "
            "OR has_any_column_privilege(current_user, 'public.payments_paymentattempt', 'UPDATE, INSERT') "
            "OR has_table_privilege(current_user, 'public.payments_paymentattempt', 'DELETE, TRUNCATE') "
            "FROM pg_catalog.pg_roles r WHERE rolname = current_user"
        )
        session, current, privileged, member, owner = cursor.fetchone()
    if session != expected or current != expected or privileged or member or owner:
        raise RuntimeError("Payment worker connection does not use the configured least-privilege role")
    logger.info("Payment worker PostgreSQL identity session_user=%s current_user=%s", session, current)


@shared_task
def scan_payment_outbox():
    if settings.PAYMENT_EMULATOR_ENABLED and settings.PAYMENT_OUTBOX_DISPATCH_ENABLED:
        _require_payment_worker_role()
    return dispatch_payment_outbox()


@shared_task(name=PAYMENT_EXECUTION_TASK, acks_late=True, reject_on_worker_lost=True)
def execute_payment_attempt(attempt_id):
    if settings.PAYMENT_EMULATOR_ENABLED:
        _require_payment_worker_role()
    # The Outbox rediscovers eligible attempts even when delivery disappears.
    return execute(attempt_id)
