import logging
from datetime import timedelta

from celery import shared_task
from django.db.models import Count, Exists, Min, OuterRef
from django.utils import timezone
from kombu.exceptions import OperationalError

from payments.models import PaymentSuccessIntent

from .coordination import InventoryPaused, inventory_transaction
from .models import (
    InventoryInitialization,
    InventoryRequest,
    Reservation,
    ReservationExpiryIntent,
    TicketType,
)
from .reservation_service import expire_reservation
from .services import Inventory, InventoryUnavailable

logger = logging.getLogger(__name__)
MAX_ATTEMPTS = 5
SCAN_LIMIT = 20
EXPIRY_BATCH_SIZE = 100


def enqueue_inventory_initialization(ticket_type_id, using):
    try:
        process_inventory_initialization.apply_async(args=(ticket_type_id, using), retry=False)
    except (OperationalError, OSError):
        logger.warning("Inventory initialization could not be dispatched for ticket %s", ticket_type_id)


def initialize_ticket_type(ticket_type_id, *, using="default"):
    """Initialize an untouched ticket type or report why it requires recovery."""
    with inventory_transaction(using=using):
        capacity = TicketType.objects.using(using).filter(pk=ticket_type_id).values_list("capacity", flat=True).first()
        if capacity is None:
            return None

        inventory = Inventory(ticket_type_id)
        if (
            InventoryInitialization.objects.using(using).filter(
                pk=ticket_type_id, initialized_at__isnull=False,
            ).exists()
            or Reservation.objects.using(using).filter(ticket_type_id=ticket_type_id).exists()
            or InventoryRequest.objects.using(using).filter(
                ticket_type_id=ticket_type_id,
            ).exclude(status=InventoryRequest.Status.PENDING).exists()
        ):
            available = inventory.available()
            if available is None:
                return {"status": "RECOVERY_REQUIRED"}
            return {"status": "ALREADY_INITIALIZED", "available": available}
        return inventory.initialize(capacity)


@shared_task
def process_inventory_initialization(ticket_type_id, using="default"):
    try:
        with inventory_transaction(using=using):
            return _process_initialization(ticket_type_id, using)
    except InventoryPaused:
        # Recovery does not spend a retry attempt. Beat will inspect the task again.
        return "PAUSED"


def _process_initialization(ticket_type_id, using):
    statuses = InventoryInitialization.Status
    tasks = InventoryInitialization.objects.using(using)
    task = tasks.select_for_update().filter(
        pk=ticket_type_id, status=statuses.PENDING, next_retry_at__lte=timezone.now(),
    ).first()
    if task is None:
        return None

    task.attempt_count += 1
    try:
        result = initialize_ticket_type(ticket_type_id, using=using)
    except InventoryUnavailable:
        task.last_error = "REDIS_UNAVAILABLE"
        if task.attempt_count >= MAX_ATTEMPTS:
            task.status = statuses.FAILED
        else:
            delay = 5 * 2 ** (task.attempt_count - 1)
            task.next_retry_at = timezone.now() + timedelta(seconds=delay)
    else:
        if result["status"] == "RECOVERY_REQUIRED":
            task.status = statuses.RECOVERY_REQUIRED
            task.last_error = "RECOVERY_REQUIRED"
        else:
            task.status = statuses.SUCCEEDED
            task.initialized_at = task.initialized_at or timezone.now()
            task.last_error = ""

    task.save(
        update_fields=["attempt_count", "status", "next_retry_at", "last_error", "initialized_at"], using=using,
    )
    return task.status


@shared_task
def scan_inventory_initializations(using="default"):
    due_ids = list(
        InventoryInitialization.objects.using(using).filter(
            status=InventoryInitialization.Status.PENDING, next_retry_at__lte=timezone.now(),
        ).order_by("next_retry_at", "pk").values_list("pk", flat=True)[:SCAN_LIMIT]
    )
    for ticket_type_id in due_ids:
        if process_inventory_initialization(ticket_type_id, using) == "PAUSED":
            break
    return len(due_ids)


@shared_task
def expire_due_reservations(using="default"):
    """Scan due holds whose expiry has not been dispatched."""
    now = timezone.now()
    dispatching = ReservationExpiryIntent.objects.using(using).filter(
        status=ReservationExpiryIntent.Status.DISPATCHING,
    )
    backlog = dispatching.aggregate(count=Count("pk"), oldest=Min("created_at"))
    if backlog["count"]:
        oldest_wait_seconds = max(0, int((now - backlog["oldest"]).total_seconds()))
        logger.warning(
            "Expiry recovery backlog pending_expiry_intents=%d oldest_wait_seconds=%d",
            backlog["count"], oldest_wait_seconds,
        )

    candidates = list(
        Reservation.objects.using(using).filter(
            ~Exists(dispatching.filter(reservation_id=OuterRef("pk"))),
            ~Exists(PaymentSuccessIntent.objects.using(using).filter(
                reservation_id=OuterRef("pk"), status=PaymentSuccessIntent.Status.DISPATCHING,
            )),
            status=Reservation.Status.HELD,
            expires_at__lte=now,
        )
        .order_by("expires_at", "pk").values_list("pk", flat=True)[:EXPIRY_BATCH_SIZE]
    )
    for reservation_id in candidates:
        try:
            status = expire_reservation(reservation_id, using=using)
        except InventoryPaused:
            break
        if status not in (
            Reservation.Status.EXPIRED, Reservation.Status.RELEASED, Reservation.Status.CONSUMED, "NOT_DUE",
        ):
            logger.error("Expiry of reservation %s requires inventory inspection (%s)", reservation_id, status)
    return len(candidates)
