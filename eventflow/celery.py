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


class PaymentWorkerDatabaseCheck(bootsteps.Step):
    def __init__(self, worker, **kwargs):
        from payments.dispatcher import PAYMENT_EXECUTION_QUEUE

        if PAYMENT_EXECUTION_QUEUE in worker.app.amqp.queues.consume_from:
            _check_payment_queue()
        super().__init__(worker, **kwargs)


class PaymentQueueConsumer(Consumer):
    def add_task_queue(self, queue, *args, **kwargs):
        from payments.dispatcher import PAYMENT_EXECUTION_QUEUE

        if queue == PAYMENT_EXECUTION_QUEUE:
            try:
                _check_payment_queue()
            except RuntimeError as error:
                logger.warning("Payment queue subscription refused: %s", error)
                return
        super().add_task_queue(queue, *args, **kwargs)


app.conf.worker_consumer = "eventflow.celery:PaymentQueueConsumer"
app.steps["worker"].add(PaymentWorkerDatabaseCheck)
