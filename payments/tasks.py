import logging

from celery import shared_task
from django.conf import settings

from payments.dispatcher import PAYMENT_EXECUTION_TASK, dispatch_payment_outbox
from payments.execution import execute
from payments.worker_permissions import require_payment_worker_role


logger = logging.getLogger(__name__)


def _require_payment_worker_role():
    session, current = require_payment_worker_role()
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



@shared_task
def scan_payment_fulfillment():
    if not settings.PAYMENT_M2_LOCAL or not settings.PAYMENT_EMULATOR_ENABLED:
        return None
    from payments.m2 import scan

    return scan()
