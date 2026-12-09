import logging
from os import environ

from celery import Celery, bootsteps
from celery.worker.consumer import Consumer

environ.setdefault("DJANGO_SETTINGS_MODULE", "eventflow.settings")

app = Celery("eventflow")
app.config_from_object("django.conf:settings", namespace="CELERY")
app.autodiscover_tasks()


logger = logging.getLogger(__name__)


def _check_payment_queue():
    from django.conf import settings
    from django.db import connection

    from payments.tasks import _require_payment_worker_role

    if not settings.PAYMENT_EMULATOR_ENABLED:
        raise RuntimeError("Payment execution queue requires PAYMENT_EMULATOR_ENABLED")
    try:
        _require_payment_worker_role()
    finally:
        # The supervisor must not pass an open startup connection to its pool.
        connection.close()


PAYMENT_FULFILLMENT_QUEUE = "payment_fulfillment"


def _check_fulfillment_queue():
    from django.db import connection

    from inventory.m2 import runtime_gate
    from inventory.services import InventoryUnavailable

    try:
        runtime_gate("default", role="verify", check_redis=True)
    except InventoryUnavailable as error:
        raise RuntimeError(str(error)) from error
    finally:
        connection.close()


class PaymentWorkerDatabaseCheck(bootsteps.Step):
    def __init__(self, worker, **kwargs):
        from payments.dispatcher import PAYMENT_EXECUTION_QUEUE

        subscribed = worker.app.amqp.queues.consume_from
        if PAYMENT_EXECUTION_QUEUE in subscribed:
            _check_payment_queue()
        if PAYMENT_FULFILLMENT_QUEUE in subscribed:
            _check_fulfillment_queue()
        super().__init__(worker, **kwargs)


class PaymentQueueConsumer(Consumer):
    def add_task_queue(self, queue, *args, **kwargs):
        from payments.dispatcher import PAYMENT_EXECUTION_QUEUE

        validators = {PAYMENT_EXECUTION_QUEUE: _check_payment_queue, PAYMENT_FULFILLMENT_QUEUE: _check_fulfillment_queue}
        if queue in validators:
            try:
                validators[queue]()
            except RuntimeError as error:
                logger.warning("Payment queue subscription refused: %s", error)
                return
        super().add_task_queue(queue, *args, **kwargs)


app.conf.worker_consumer = "eventflow.celery:PaymentQueueConsumer"
app.steps["worker"].add(PaymentWorkerDatabaseCheck)
