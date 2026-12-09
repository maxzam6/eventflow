import re
from urllib.parse import urlsplit
from uuid import UUID

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import connections, transaction
from psycopg import sql
from redis.exceptions import RedisError

from inventory.coordination import recovery_lock
from inventory.models import InventoryM2Gate
from inventory.services import redis_client
from payments.management.commands.configure_payment_worker import _grant
from payments.m2 import _clock_budget
from payments.worker_permissions import role_boundary_error, runtime_privilege_error


LEDGER = (
    "public.payments_paymentsuccessintent", "public.payments_paymentcollectionevidence",
    "public.payments_paymentreceiptverification", "public.payments_paymentcaptureobservation",
    "public.payments_paymentcaptureconflict",
)
ATTEMPT = "public.payments_paymentattempt"
HOLD = "public.inventory_reservation"
SALE = "public.orders_order"
CONTROL = "public.inventory_inventorycontrol"
GATE = "public.inventory_inventorym2gate"
ONLINE = "public.payments_apply_m2_online(uuid, jsonb)"
TRIGGER = "public.payments_m2_check_ledger()"


class Command(BaseCommand):
    help = "Provision the isolated Emulator M2 generation after the old writers have been drained"

    def add_arguments(self, parser):
        parser.add_argument("--database", default="default")
        parser.add_argument("--close", action="store_true")
        parser.add_argument("--writer")
        parser.add_argument("--payment-worker")
        parser.add_argument("--verifier")
        parser.add_argument("--function-owner")
        parser.add_argument("--redis-writer")
        parser.add_argument("--rollout-sha256")

    def handle(self, *, database, close, writer, payment_worker, verifier, function_owner, redis_writer,
               rollout_sha256, **options):
        db = connections[database]
        if close:
            with transaction.atomic(using=database):
                InventoryM2Gate.objects.using(database).filter(pk=1).update(accepting=False)
            return
        if not (settings.PAYMENT_EMULATOR_ENABLED and settings.PAYMENT_M2_LOCAL):
            raise CommandError("M2 provisioning requires the isolated Emulator configuration")
        if _clock_budget() is None:
            raise CommandError("Supply an explicit clock policy for the isolated Emulator")
        roles = (writer, payment_worker, verifier, function_owner)
        if not all(roles) or len(set(roles)) != len(roles) or not redis_writer or redis_writer == "default":
            raise CommandError("Supply separate M2 database roles and a dedicated Redis writer")
        if not rollout_sha256 or not re.fullmatch(r"[a-f0-9]{64}", rollout_sha256):
            raise CommandError("Supply the digest of the completed deployment-generation evidence")
        try:
            generation = UUID(settings.PAYMENT_M2_GENERATION)
        except ValueError as exc:
            raise CommandError("M2 generation is missing") from exc
        if db.settings_dict["HOST"] not in ("127.0.0.1", "::1", "localhost"):
            raise CommandError("M2 provisioning is currently restricted to loopback databases")
        with recovery_lock(using=database), transaction.atomic(using=database, durable=True), db.cursor() as cursor:
            self._redis_barrier(redis_writer)
            self._roles(cursor, roles)
            self._permissions(cursor, writer, payment_worker, verifier, function_owner)
            if error := runtime_privilege_error(cursor, payment_worker):
                raise CommandError(error)
            for role in (writer, verifier):
                cursor.execute(
                    "SELECT has_table_privilege(%s, %s, 'INSERT, UPDATE, DELETE, TRUNCATE, TRIGGER') "
                    "OR has_any_column_privilege(%s, %s, 'INSERT, UPDATE')",
                    [role, LEDGER[2], role, LEDGER[2]],
                )
                if cursor.fetchone()[0]:
                    raise CommandError("Only the controlled online function may write a receipt")
            InventoryM2Gate.objects.using(database).update_or_create(pk=1, defaults={
                "generation": generation, "writer_role": writer, "payment_role": payment_worker,
                "verifier_role": verifier, "redis_writer": redis_writer, "rollout_digest": rollout_sha256,
                "accepting": True,
            })
        self.stdout.write("Opened the isolated M2 cohort gate for the verified generation.")

    @staticmethod
    def _redis_barrier(writer):
        endpoint = urlsplit(settings.INVENTORY_REDIS_URL)
        admin = urlsplit(settings.PAYMENT_M2_REDIS_ADMIN_URL)
        if endpoint.hostname not in ("127.0.0.1", "::1", "localhost") or (
            endpoint.hostname, endpoint.port, endpoint.path
        ) != (admin.hostname, admin.port, admin.path):
            raise CommandError("Writer and administrator must use the same isolated loopback Redis instance")
        try:
            with redis_client(settings.PAYMENT_M2_REDIS_ADMIN_URL, 3, decode_responses=True) as redis:
                admin_user = redis.execute_command("ACL", "WHOAMI")
                enabled = {name for name in redis.acl_users() if "on" in redis.acl_getuser(name)["flags"]}
                connected = {client["user"] for client in redis.client_list()}
                if redis.info("replication").get("role") != "master" or admin_user in (writer, "default") or (
                    enabled != {admin_user, writer} or not connected <= enabled
                ):
                    raise CommandError("Retire legacy Redis users and disconnect their clients before opening M2")
            with redis_client(settings.INVENTORY_REDIS_URL, 3, decode_responses=True) as redis:
                if redis.execute_command("ACL", "WHOAMI") != writer:
                    raise CommandError("Configured inventory Redis identity is not the authorized generation")
        except RedisError as exc:
            raise CommandError("Could not verify the isolated Redis writer barrier") from exc

    @staticmethod
    def _roles(cursor, roles):
        cursor.execute("SELECT rolname, rolcanlogin FROM pg_roles WHERE rolname = ANY(%s)", [list(roles)])
        if dict(cursor.fetchall()) != dict(zip(roles, (True, True, True, False))):
            raise CommandError("Expected three dedicated logins and one NOLOGIN function owner")
        for role in roles:
            if error := role_boundary_error(cursor, role):
                raise CommandError(f"{role}: {error}")
        cursor.execute(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND "
            "backend_type='client backend' AND pid<>pg_backend_pid() AND NOT (usename=ANY(%s)))",
            [list(roles[:3])],
        )
        if cursor.fetchone()[0]:
            raise CommandError("Unrecognized database sessions have not drained")

    @staticmethod
    def _permissions(cursor, writer, payment_worker, verifier, owner):
        reads = (
            *LEDGER, ATTEMPT, HOLD, SALE, CONTROL, GATE, "public.inventory_inventoryrequest",
            "public.inventory_reservationexpiryintent", "public.orders_orderreleaseintent",
            "public.payments_paymentprovideraccount", "public.inventory_tickettype",
        )
        for role in (verifier, owner):
            _grant(cursor, "USAGE ON SCHEMA public", role)
            _grant(cursor, "SELECT ON " + ", ".join(reads), role)
        _grant(cursor, f"SELECT ON {GATE}, {LEDGER[0]}, {LEDGER[3]}, {LEDGER[4]}", writer)
        _grant(cursor, f"SELECT ON {GATE}, {LEDGER[4]}", payment_worker)

        _grant(cursor, f"INSERT ON {LEDGER[0]}, {LEDGER[1]}, {LEDGER[4]}", verifier)
        _grant(cursor, f'UPDATE (status, operation_id, "authorization", freeze_reason, next_action_at, guard_cleared_at) ON {LEDGER[0]}' , verifier)
        _grant(cursor, "UPDATE (status, succeeded_at, updated_at, provider_payment_id, last_provider_status, "
                       "dispatch_lease_token, dispatch_lease_until, reconciliation_lease_token, "
                       f"reconciliation_lease_until, next_reconcile_at) ON {ATTEMPT}", verifier)
        for role in (verifier, owner):
            _grant(cursor, f"UPDATE (id) ON {HOLD}", role)
            _grant(cursor, f"UPDATE (order_id) ON {SALE}", role)
        _grant(cursor, f"INSERT (id, writes_paused), UPDATE (writes_paused) ON {CONTROL}", verifier)
        _grant(cursor, f"INSERT ON {LEDGER[2]}", owner)
        _grant(cursor, f"UPDATE (status, applied_receipt_id) ON {LEDGER[0]}", owner)
        _grant(cursor, f"UPDATE (status) ON {ATTEMPT}, {HOLD}", owner)
        _grant(cursor, f"UPDATE (status, paid_at, updated_at) ON {SALE}", owner)
        for signature in (ONLINE, TRIGGER):
            cursor.execute(sql.SQL("ALTER FUNCTION " + signature + " OWNER TO {}").format(sql.Identifier(owner)))
        _grant(cursor, "EXECUTE ON FUNCTION " + ONLINE, verifier)
