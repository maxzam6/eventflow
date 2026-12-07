from celery import shared_task

from payments.dispatcher import dispatch_payment_outbox


@shared_task
def scan_payment_outbox():
    return dispatch_payment_outbox()
