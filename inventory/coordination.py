from contextlib import contextmanager

from django.db import connections, transaction

from .models import InventoryControl

# EventFlow inventory lock, shared by writers and the offline recovery command.
LOCK_ID = 0x455646494E56


class InventoryPaused(Exception):
    pass


@contextmanager
def inventory_transaction(*, using="default", require_open=True, durable=False):
    with transaction.atomic(using=using, durable=durable):
        with connections[using].cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock_shared(%s)", [LOCK_ID])
        if require_open and InventoryControl.objects.using(using).filter(pk=1, writes_paused=True).exists():
            raise InventoryPaused("Inventory writes are paused for recovery")
        yield


@contextmanager
def recovery_lock(*, using="default"):
    connection = connections[using]
    if not connection.get_autocommit():
        raise RuntimeError("Inventory recovery requires an autocommit PostgreSQL connection")
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_try_advisory_lock(%s)", [LOCK_ID])
        if not cursor.fetchone()[0]:
            raise InventoryPaused("Inventory recovery could not acquire the exclusive lock")
    try:
        yield
    finally:
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_unlock(%s)", [LOCK_ID])
