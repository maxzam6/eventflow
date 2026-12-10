#!/usr/bin/env python3
"""Provision isolated per-run EventFlow performance test data and Django sessions.

Run inside a dedicated, ephemeral Django/PostgreSQL/Redis stack (NEVER production or
shared dev containers). Does not modify business state machines or delete any rows.

Example (inside isolated web container, after `manage.py migrate --noinput`):
    /app/.venv/bin/python /path/to/prepare_perf_data.py \
        --confirm-isolated \
        --run-id smoke01 \
        --users 5 \
        --capacity 50 \
        --price 10.00 \
        --currency USD \
        --sessions-out /tmp/smoke01-sessions.json \
        --manifest-out /tmp/smoke01-manifest.json
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import secrets
import sys
from urllib.parse import urlsplit


RUN_ID_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,30}$")
ALLOWED_HOSTS = {"127.0.0.1", "localhost", "::1", "postgres", "redis"}


def _check_isolated_host(url_or_host: str, label: str) -> None:
    host = urlsplit(url_or_host).hostname if "://" in url_or_host else url_or_host
    if host not in ALLOWED_HOSTS:
        raise SystemExit(
            f"REFUSED: {label} host {host!r} is not an isolated local/compose target ({sorted(ALLOWED_HOSTS)})."
        )


def _preflight(args: argparse.Namespace) -> None:
    if not args.confirm_isolated:
        raise SystemExit("REFUSED: Pass --confirm-isolated only against a dedicated ephemeral test environment.")
    if not RUN_ID_RE.fullmatch(args.run_id):
        raise SystemExit("REFUSED: --run-id must match ^[a-z0-9][a-z0-9-]{1,30}$.")
    if args.users < 1 or args.capacity < 1:
        raise SystemExit("REFUSED: --users and --capacity must be positive integers.")

    if os.environ.get("PAYMENT_EMULATOR_ENABLED") == "1" or os.environ.get("PAYMENT_M2_LOCAL") == "1":
        raise SystemExit("REFUSED: Disable PAYMENT_EMULATOR_ENABLED and PAYMENT_M2_LOCAL for k6 perf prep.")

    from django.conf import settings

    db_cfg = settings.DATABASES["default"]
    _check_isolated_host(str(db_cfg.get("HOST", "")), "POSTGRES_HOST")
    if db_cfg.get("NAME") == "eventflow" and not args.allow_shared_db_name:
        raise SystemExit(
            "REFUSED: POSTGRES_DB='eventflow' looks like the shared dev database. "
            "Use a dedicated database (e.g. eventflow_perf_<run_id>) or pass --allow-shared-db-name on an ephemeral container."
        )

    for attr in (
        "CELERY_BROKER_URL",
        "WAITING_ROOM_REDIS_URL",
        "INVENTORY_REDIS_URL",
    ):
        _check_isolated_host(getattr(settings, attr, ""), attr)

    wr_prefix = getattr(settings, "WAITING_ROOM_REDIS_PREFIX", "")
    if "perf" not in wr_prefix.lower():
        raise SystemExit(
            f"REFUSED: WAITING_ROOM_REDIS_PREFIX={wr_prefix!r} must include 'perf' for namespace isolation "
            "(e.g. eventflow:wr:perf-<run_id>)."
        )

    if settings.TICKET_PRICE_CURRENCY and settings.TICKET_PRICE_CURRENCY != args.currency:
        raise SystemExit(
            f"REFUSED: Server TICKET_PRICE_CURRENCY={settings.TICKET_PRICE_CURRENCY!r} != --currency={args.currency!r}. "
            "Keep them identical to avoid outbound exchange-rate calls."
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm-isolated", action="store_true")
    parser.add_argument("--allow-shared-db-name", action="store_true")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--user-prefix", default="perf_u_")
    parser.add_argument("--users", type=int, default=10)
    parser.add_argument("--capacity", type=int, default=100)
    parser.add_argument("--price", default="10.00")
    parser.add_argument("--currency", default="USD")
    parser.add_argument("--sessions-out", required=True)
    parser.add_argument("--manifest-out", required=True)
    args = parser.parse_args()

    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "eventflow.settings")
    import django

    django.setup()
    _preflight(args)

    from importlib import import_module
    from django.conf import settings
    from django.contrib.auth import BACKEND_SESSION_KEY, HASH_SESSION_KEY, SESSION_KEY, get_user_model
    from events.models import Event
    from inventory.models import InventoryInitialization, TicketType
    from inventory.services import PREFIX as INVENTORY_REDIS_PREFIX
    from inventory.tasks import process_inventory_initialization

    slug = f"perf-{args.run_id}"
    if Event.objects.filter(slug=slug).exists():
        raise SystemExit(f"REFUSED: Event slug {slug!r} already exists; use a fresh --run-id.")

    event = Event.objects.create(
        name=f"Perf Run {args.run_id}",
        slug=slug,
        is_published=True,
        waiting_room_enabled=True,
    )
    ticket = TicketType.objects.create(
        event=event,
        name=f"Perf Ticket {args.run_id}",
        price=Decimal(args.price),
        capacity=args.capacity,
        is_active=True,
    )
    init_status = process_inventory_initialization(ticket.pk)
    if init_status != InventoryInitialization.Status.SUCCEEDED:
        raise SystemExit(f"Inventory initialization failed for ticket {ticket.pk}: status={init_status!r}")

    User = get_user_model()
    session_engine = import_module(settings.SESSION_ENGINE)
    backend = getattr(
        settings,
        "AUTHENTICATION_BACKENDS",
        ["django.contrib.auth.backends.ModelBackend"],
    )[0]

    sessions = []
    # Random unusable-for-reuse per-run password; never logged or stored in VCS.
    ephemeral_password = secrets.token_urlsafe(24)
    for idx in range(1, args.users + 1):
        username = f"{args.user_prefix}{args.run_id}_{idx:04d}"
        user = User.objects.create_user(username=username, password=ephemeral_password)
        store = session_engine.SessionStore()
        store[SESSION_KEY] = str(user.pk)
        store[BACKEND_SESSION_KEY] = backend
        store[HASH_SESSION_KEY] = user.get_session_auth_hash()
        store.save()
        sessions.append({
            "username": username,
            "user_id": user.pk,
            "sessionid": store.session_key,
        })

    sessions_path = Path(args.sessions_out)
    sessions_path.parent.mkdir(parents=True, exist_ok=True)
    sessions_path.write_text(json.dumps(sessions, indent=2), encoding="utf-8")
    try:
        os.chmod(sessions_path, 0o600)
    except OSError:
        pass

    manifest = {
        "run_id": args.run_id,
        "created_at_utc": datetime.now(UTC).isoformat(),
        "event_id": event.pk,
        "event_slug": event.slug,
        "ticket_type_id": ticket.pk,
        "ticket_capacity": ticket.capacity,
        "ticket_price": str(ticket.price),
        "currency": args.currency,
        "user_prefix": f"{args.user_prefix}{args.run_id}_",
        "user_count": len(sessions),
        "postgres_db": settings.DATABASES["default"]["NAME"],
        "waiting_room_redis_prefix": settings.WAITING_ROOM_REDIS_PREFIX,
        "inventory_redis_prefix": INVENTORY_REDIS_PREFIX,
        "inventory_init_status": str(init_status),
    }
    manifest_path = Path(args.manifest_out)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
