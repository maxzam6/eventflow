#!/usr/bin/env python3
"""Read-only post-run convergence auditor for isolated EventFlow k6 test environments.

Inspects PostgreSQL tables and Redis DB 0 / DB 2 / DB 4 for the run recorded in
--manifest. NEVER deletes database records and NEVER flushes Redis.

Exit codes:
  0  - Fully converged; safe to destroy the dedicated ephemeral test containers/network.
  2  - NOT converged (in-flight intents, held reservations, pending orders, queued Celery
       tasks, active Waiting Room sessions, or Redis/DB stock mismatch remain).
"""

from __future__ import annotations

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import sys


def _count_by(queryset, field: str) -> dict[str, int]:
    counts: Counter[str] = Counter()
    for value in queryset.values_list(field, flat=True):
        counts[str(value)] += 1
    return dict(sorted(counts.items()))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, help="Path to manifest JSON written by prepare_perf_data.py")
    args = parser.parse_args()

    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    event_id = int(manifest["event_id"])
    ticket_type_id = int(manifest["ticket_type_id"])
    capacity = int(manifest["ticket_capacity"])
    wr_prefix = manifest["waiting_room_redis_prefix"]
    inv_prefix = manifest["inventory_redis_prefix"]

    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "eventflow.settings")
    import django

    django.setup()

    from django.conf import settings
    from redis import Redis
    from inventory.models import (
        InventoryControl,
        InventoryInitialization,
        InventoryRequest,
        Reservation,
        ReservationExpiryIntent,
    )
    from orders.models import Order, OrderReleaseIntent
    from payments.models import PaymentAttempt, PaymentDispatchOutbox, PaymentSuccessIntent

    # --- 1. PostgreSQL read-only state inspection ---
    inv_requests = InventoryRequest.objects.filter(ticket_type_id=ticket_type_id)
    reservations = Reservation.objects.filter(ticket_type_id=ticket_type_id)
    expiry_intents = ReservationExpiryIntent.objects.filter(reservation__ticket_type_id=ticket_type_id)
    orders = Order.objects.filter(reservation__ticket_type_id=ticket_type_id)
    release_intents = OrderReleaseIntent.objects.filter(order__reservation__ticket_type_id=ticket_type_id)
    payment_attempts = PaymentAttempt.objects.filter(reservation__ticket_type_id=ticket_type_id)
    payment_outbox = PaymentDispatchOutbox.objects.filter(
        payment_attempt__reservation__ticket_type_id=ticket_type_id
    )
    payment_intents = PaymentSuccessIntent.objects.filter(reservation__ticket_type_id=ticket_type_id)
    init_row = InventoryInitialization.objects.filter(ticket_type_id=ticket_type_id).first()
    writes_paused = InventoryControl.objects.filter(pk=1, writes_paused=True).exists()

    pg_report = {
        "inventory_requests": _count_by(inv_requests, "status"),
        "reservations": _count_by(reservations, "status"),
        "reservation_expiry_intents": _count_by(expiry_intents, "status"),
        "orders": _count_by(orders, "status"),
        "order_release_intents": _count_by(release_intents, "status"),
        "payment_attempts": _count_by(payment_attempts, "status"),
        "payment_outbox": _count_by(payment_outbox, "status"),
        "payment_success_intents": _count_by(payment_intents, "status"),
        "inventory_initialization_status": init_row.status if init_row else None,
        "inventory_writes_paused": writes_paused,
    }

    # --- 2. Redis read-only inspection (DB 0 broker, DB 2 waiting room, DB 4 inventory) ---
    broker_queues = {}
    with Redis.from_url(settings.CELERY_BROKER_URL, socket_timeout=3, decode_responses=True) as broker:
        for qname in ("celery", "payment_execution", "payment_fulfillment"):
            broker_queues[qname] = int(broker.llen(qname))

    wr_root = f"{wr_prefix}:v3:{{event:{event_id}}}"
    with Redis.from_url(settings.WAITING_ROOM_REDIS_URL, socket_timeout=3, decode_responses=True) as wr_redis:
        wr_report = {
            "root": wr_root,
            "queue_zcard": int(wr_redis.zcard(f"{wr_root}:queue")),
            "waiting_zcard": int(wr_redis.zcard(f"{wr_root}:waiting")),
            "active_zcard": int(wr_redis.zcard(f"{wr_root}:active")),
        }

    inv_root = f"{inv_prefix}:{{ticket_type:{ticket_type_id}}}"
    with Redis.from_url(settings.INVENTORY_REDIS_URL, socket_timeout=3, decode_responses=True) as inv_redis:
        stock_raw = inv_redis.get(f"{inv_root}:stock")
        expiry_zcard = int(inv_redis.zcard(f"{inv_root}:expiry"))
        maintenance_exists = bool(inv_redis.exists(f"{inv_prefix}:maintenance"))

    held_qty = sum(
        reservations.filter(status__in=[Reservation.Status.HELD, Reservation.Status.CONSUMED]).values_list(
            "quantity", flat=True
        )
    )
    expected_stock = capacity - held_qty
    inv_report = {
        "root": inv_root,
        "stock_redis": int(stock_raw) if stock_raw is not None else None,
        "expected_stock": expected_stock,
        "expiry_zcard": expiry_zcard,
        "maintenance_exists": maintenance_exists,
    }

    # --- 3. Strict convergence evaluation (no unresolved work allowed) ---
    blockers: list[str] = []
    if pg_report["inventory_requests"].get("PENDING", 0) > 0:
        blockers.append("PENDING InventoryRequest rows remain")
    if pg_report["reservations"].get("HELD", 0) > 0:
        blockers.append("HELD Reservation rows remain (not expired or released)")
    if pg_report["reservation_expiry_intents"].get("DISPATCHING", 0) > 0:
        blockers.append("DISPATCHING ReservationExpiryIntent rows remain")
    if pg_report["orders"].get("PENDING_PAYMENT", 0) > 0:
        blockers.append("PENDING_PAYMENT Order rows remain")
    if pg_report["orders"].get("RECONCILING", 0) > 0:
        blockers.append("RECONCILING Order rows remain")
    if pg_report["order_release_intents"].get("PREPARED", 0) > 0 or pg_report["order_release_intents"].get(
        "DISPATCHING", 0
    ) > 0:
        blockers.append("Unfinished OrderReleaseIntent rows (PREPARED/DISPATCHING) remain")
    if pg_report["payment_attempts"] or pg_report["payment_outbox"] or pg_report["payment_success_intents"]:
        blockers.append("Unexpected PaymentAttempt / PaymentDispatchOutbox / PaymentSuccessIntent rows exist")
    if init_row and init_row.status != InventoryInitialization.Status.SUCCEEDED:
        blockers.append(f"InventoryInitialization status is {init_row.status}")
    if writes_paused:
        blockers.append("InventoryControl.writes_paused is True")
    if any(depth > 0 for depth in broker_queues.values()):
        blockers.append(f"Non-empty Celery broker queues: {broker_queues}")
    if wr_report["queue_zcard"] > 0 or wr_report["waiting_zcard"] > 0 or wr_report["active_zcard"] > 0:
        blockers.append(f"Non-empty Waiting Room live indexes: {wr_report}")
    if inv_report["stock_redis"] != expected_stock:
        blockers.append(
            f"Redis stock ({inv_report['stock_redis']}) disagrees with expected PostgreSQL balance ({expected_stock})"
        )
    if inv_report["expiry_zcard"] != pg_report["reservations"].get("HELD", 0):
        blockers.append(
            f"Redis expiry ZCARD ({inv_report['expiry_zcard']}) disagrees with HELD count ({pg_report['reservations'].get('HELD', 0)})"
        )
    if inv_report["maintenance_exists"]:
        blockers.append("Inventory Redis maintenance key is present")

    converged = len(blockers) == 0
    report = {
        "run_id": manifest["run_id"],
        "event_id": event_id,
        "ticket_type_id": ticket_type_id,
        "converged": converged,
        "verdict": "READY_FOR_EPHEMERAL_TEARDOWN" if converged else "NOT_CONVERGED",
        "blockers": blockers,
        "postgres": pg_report,
        "celery_broker_queues": broker_queues,
        "waiting_room_redis": wr_report,
        "inventory_redis": inv_report,
    }
    print(json.dumps(report, indent=2))
    return 0 if converged else 2


if __name__ == "__main__":
    sys.exit(main())
