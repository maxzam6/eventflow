from dataclasses import dataclass
from datetime import timedelta
from random import uniform
from uuid import UUID

from django.conf import settings
from django.contrib.postgres.functions import RandomUUID
from django.db import transaction
from django.db.models import F, Q
from django.db.models.functions import Now
from kombu import Exchange, Queue
from kombu.exceptions import OperationalError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from eventflow.celery import app
from payments.models import PaymentAttemptStatus, PaymentDispatchOutbox, PaymentDispatchOutboxStatus as Status
from payments.provider_emulator import PROVIDER


PAYMENT_EXECUTION_TASK = "payments.execute_payment_attempt"
PAYMENT_EXECUTION_QUEUE = "payment_execution"


@dataclass(frozen=True)
class OutboxClaim:
    outbox_id: UUID
    payment_attempt_id: UUID
    token: UUID
    attempts: int


def _claim_batch(*, limit, lease_seconds, using):
    if not transaction.get_autocommit(using):
        raise RuntimeError("Outbox dispatch requires an autocommit connection")

    with transaction.atomic(using=using, durable=True):
        rows = PaymentDispatchOutbox.objects.using(using)
        locked_ids = rows.select_for_update(skip_locked=True, of=("self",)).values_list("pk", flat=True)
        expired_ids = list(
            locked_ids.filter(status=Status.PUBLISHING, publish_lease_until__lte=Now())
            .order_by("publish_lease_until", "created_at", "id")[:limit]
        )
        remaining = limit - len(expired_ids)
        due = Q(status=Status.PENDING)
        if settings.PAYMENT_EMULATOR_ENABLED:
            recovery = (
                Q(status=Status.PUBLISHED, payment_attempt__provider=PROVIDER)
                & (
                    Q(payment_attempt__status=PaymentAttemptStatus.DISPATCHING)
                    | (
                        Q(payment_attempt__status=PaymentAttemptStatus.UNKNOWN,
                          payment_attempt__provider_dispatch_started_at__isnull=False)
                        & (Q(payment_attempt__next_reconcile_at__isnull=True)
                           | Q(payment_attempt__next_reconcile_at__lte=Now()))
                    )
                )
                & (Q(payment_attempt__dispatch_lease_until__isnull=True)
                   | Q(payment_attempt__dispatch_lease_until__lte=Now()))
                & (Q(payment_attempt__reconciliation_lease_until__isnull=True)
                   | Q(payment_attempt__reconciliation_lease_until__lte=Now()))
            )
            due |= recovery
        ids = expired_ids + list(
            locked_ids.filter(due, next_attempt_at__lte=Now())
            .order_by("next_attempt_at", "created_at", "id")[:remaining]
        )
        if not ids:
            return []

        claimed = rows.filter(pk__in=ids)
        claimed.update(
            status=Status.PUBLISHING,
            publish_lease_token=RandomUUID(),
            publish_lease_until=Now() + timedelta(seconds=lease_seconds),
            publish_attempts=F("publish_attempts") + 1,
            updated_at=Now(),
        )
        claims = {
            values[0]: OutboxClaim(*values)
            for values in claimed.values_list("pk", "payment_attempt_id", "publish_lease_token", "publish_attempts")
        }
        return [claims[pk] for pk in ids]


def _publish(payment_attempt_id):
    # A Queue object declares a producer destination without adding it to the worker's subscription list.
    exchange = Exchange(PAYMENT_EXECUTION_QUEUE, type="direct")
    queue = Queue(PAYMENT_EXECUTION_QUEUE, exchange, routing_key=PAYMENT_EXECUTION_QUEUE)
    timeout = settings.PAYMENT_OUTBOX_SOCKET_TIMEOUT_SECONDS
    transport_options = {
        **app.conf.broker_transport_options,
        "socket_connect_timeout": timeout,
        "socket_timeout": timeout,
        "retry_on_timeout": False,
    }
    with app.connection_for_write(connect_timeout=timeout, transport_options=transport_options) as connection:
        connection.ensure_connection(max_retries=0)
        producer = app.amqp.Producer(connection.default_channel, auto_declare=False)
        app.send_task(
            PAYMENT_EXECUTION_TASK, args=[str(payment_attempt_id)], queue=queue,
            exchange=exchange.name, routing_key=queue.routing_key, producer=producer, retry=False, ignore_result=True,
        )


def _owned_row(claim, using):
    return PaymentDispatchOutbox.objects.using(using).filter(
        pk=claim.outbox_id, status=Status.PUBLISHING, publish_lease_token=claim.token, publish_lease_until__gt=Now(),
    )


def _mark_published(claim, using):
    redelivery = {}
    if settings.PAYMENT_EMULATOR_ENABLED:
        redelivery["next_attempt_at"] = Now() + timedelta(seconds=settings.PAYMENT_EXECUTION_REDELIVERY_SECONDS)
    return _owned_row(claim, using).update(
        status=Status.PUBLISHED, published_at=Now(), last_error="",
        publish_lease_token=None, publish_lease_until=None, updated_at=Now(), **redelivery,
    )


def _retry_delay(attempts):
    base = settings.PAYMENT_OUTBOX_RETRY_BASE_SECONDS
    maximum = settings.PAYMENT_OUTBOX_RETRY_MAX_SECONDS
    # Bound the exponent before evaluating it, even for rows with a long retry history.
    delay = min(base * 2 ** min(attempts - 1, maximum.bit_length()), maximum)
    return timedelta(seconds=uniform(delay / 2, delay))


def _publish_error_code(error):
    cause = error.__cause__
    if isinstance(error, (TimeoutError, RedisTimeoutError)) or isinstance(cause, (TimeoutError, RedisTimeoutError)):
        return "PUBLISH_TIMEOUT"
    if isinstance(error, (OSError, OperationalError, RedisConnectionError)):
        return "BROKER_UNAVAILABLE"
    return "PUBLISH_ERROR"


def _schedule_retry(claim, error, using):
    return _owned_row(claim, using).update(
        status=Status.PENDING, next_attempt_at=Now() + _retry_delay(claim.attempts),
        publish_lease_token=None, publish_lease_until=None,
        last_error=_publish_error_code(error), updated_at=Now(),
    )


def dispatch_payment_outbox(*, using="default"):
    """Publish at most one batch, with each broker call outside the claim transaction."""
    result = {"claimed": 0, "published": 0, "failed": 0, "stale": 0}
    if not settings.PAYMENT_OUTBOX_DISPATCH_ENABLED:
        return result

    limit = settings.PAYMENT_OUTBOX_BATCH_SIZE
    lease = settings.PAYMENT_OUTBOX_LEASE_SECONDS
    if limit < 1 or not 0 < settings.PAYMENT_OUTBOX_SOCKET_TIMEOUT_SECONDS < lease:
        raise ValueError("Outbox requires a positive batch size and a lease longer than the socket timeout")
    if not 0 < settings.PAYMENT_OUTBOX_RETRY_BASE_SECONDS <= settings.PAYMENT_OUTBOX_RETRY_MAX_SECONDS:
        raise ValueError("Outbox retry delays must be positive with the cap at least the base delay")

    if settings.PAYMENT_EMULATOR_ENABLED and settings.PAYMENT_EXECUTION_REDELIVERY_SECONDS <= 0:
        raise ValueError("Payment redelivery grace must be positive")
    claims = _claim_batch(limit=limit, lease_seconds=lease, using=using)
    result["claimed"] = len(claims)
    for claim in claims:
        # A later item in the batch may have expired while we were publishing earlier items.
        if not _owned_row(claim, using).exists():
            result["stale"] += 1
            continue
        try:
            _publish(claim.payment_attempt_id)
        except Exception as error:
            updated = _schedule_retry(claim, error, using)
            result["failed" if updated else "stale"] += 1
        else:
            updated = _mark_published(claim, using)
            result["published" if updated else "stale"] += 1
    return result
