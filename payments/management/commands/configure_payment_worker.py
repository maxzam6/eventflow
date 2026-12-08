from django.core.management.base import BaseCommand, CommandError
from django.db import connections, transaction
from psycopg import sql


FUNCTIONS = (
    "public.payments_authorize_emulator_send(uuid, uuid, bigint, text, text, text)",
    "public.payments_lock_emulator_hold(uuid)",
    "public.payments_observe_emulator_capture(uuid, text)",
    "public.payments_finish_emulator_execution(uuid, uuid, text, text, double precision)",
    "public.payments_claim_emulator_execution(uuid, integer)",
    "public.payments_close_unsent_emulator_attempt(uuid, uuid)",
)
ATTEMPT = "public.payments_paymentattempt"
GATE = "public.payments_paymentdispatchgate"
OBSERVATION = "public.payments_paymentcaptureobservation"
OUTBOX = "public.payments_paymentdispatchoutbox"
ACCOUNT = "public.payments_paymentprovideraccount"
HOLD = "public.inventory_reservation"
ORDER = "public.orders_order"
CONTROL = "public.inventory_inventorycontrol"
REQUEST = "public.inventory_inventoryrequest"
RELEASE = "public.orders_orderreleaseintent"
EXPIRY = "public.inventory_reservationexpiryintent"
PROTECTED = (
    "provider_account_ref_id", "provider_dispatch_started_at", "provider_acceptance_deadline",
    "provider_dispatch_amount", "provider_dispatch_currency", "provider_conversion_version",
)
RESULT_COLUMNS = (
    "status", "failed_at", "failure_code", "provider_payment_id", "last_provider_status", "last_reconciled_at",
    "next_reconcile_at",
)
LEASE_COLUMNS = (
    "dispatch_lease_until", "dispatch_lease_token", "reconciliation_lease_until", "reconciliation_lease_token",
)


def _grant(cursor, privileges, role):
    # Privilege strings are fixed in this module. Role names are SQL identifiers.
    cursor.execute(sql.SQL("GRANT " + privileges + " TO {}").format(sql.Identifier(role)))


class Command(BaseCommand):
    help = "Configure existing least-privilege PostgreSQL roles for the dedicated Emulator payment worker"

    def add_arguments(self, parser):
        parser.add_argument("runtime")
        parser.add_argument("function_owner")
        parser.add_argument("--database", default="default")

    def handle(self, runtime, function_owner, database, **options):
        if runtime == function_owner:
            raise CommandError("The runtime and function owner must be different roles")
        with transaction.atomic(using=database), connections[database].cursor() as cursor:
            self._check_roles(cursor, runtime, function_owner)
            for role in (runtime, function_owner):
                _grant(cursor, "USAGE ON SCHEMA public", role)
            _grant(cursor, f"SELECT ON {ATTEMPT}, {OUTBOX}, {ACCOUNT}, {CONTROL}, {HOLD}, {REQUEST}", runtime)
            _grant(cursor, f"SELECT ON {OBSERVATION}", runtime)
            # Remove the column grants used by the earlier Runtime worker.
            cursor.execute(sql.SQL(
                f"REVOKE UPDATE ({', '.join(LEASE_COLUMNS)}, dispatch_attempts, reconciliation_attempts, updated_at) "
                f"ON {ATTEMPT} FROM {{}}"
            ).format(sql.Identifier(runtime)))
            _grant(cursor, (
                "UPDATE (status, publish_attempts, next_attempt_at, publish_lease_until, "
                f"publish_lease_token, published_at, last_error, updated_at) ON {OUTBOX}"
            ), runtime)

            _grant(cursor, f"SELECT ON {ATTEMPT}, {GATE}, {ACCOUNT}, {HOLD}, {ORDER}, {CONTROL}, {RELEASE}, {EXPIRY}", function_owner)
            _grant(cursor, (
                f"UPDATE ({', '.join(PROTECTED + RESULT_COLUMNS + LEASE_COLUMNS)}, "
                f"dispatch_attempts, reconciliation_attempts, updated_at) ON {ATTEMPT}"
            ), function_owner)
            # PostgreSQL row-lock clauses require UPDATE privilege on a column.
            _grant(cursor, f"UPDATE (id) ON {HOLD}", function_owner)
            _grant(cursor, f"UPDATE (order_id, status, updated_at) ON {ORDER}", function_owner)
            _grant(cursor, f"UPDATE (enabled) ON {GATE}", function_owner)
            _grant(cursor, f"SELECT, INSERT ON {OBSERVATION}", function_owner)
            _grant(cursor, "USAGE ON SEQUENCE public.payments_paymentcaptureobservation_id_seq", function_owner)
            for signature in FUNCTIONS:
                cursor.execute(sql.SQL("ALTER FUNCTION " + signature + " OWNER TO {}").format(sql.Identifier(function_owner)))
                _grant(cursor, "EXECUTE ON FUNCTION " + signature, runtime)
            self._check_runtime_privileges(cursor, runtime)

        self.stdout.write(self.style.SUCCESS("Payment worker and controlled function permissions verified."))

    @staticmethod
    def _check_roles(cursor, runtime, function_owner):
        cursor.execute(
            "SELECT rolname, rolcanlogin, rolsuper OR rolcreatedb OR rolcreaterole OR rolbypassrls OR rolreplication "
            "FROM pg_roles WHERE rolname IN (%s, %s)", [runtime, function_owner],
        )
        roles = {name: (login, privileged) for name, login, privileged in cursor.fetchall()}
        if roles != {runtime: (True, False), function_owner: (False, False)}:
            raise CommandError("Expected an unprivileged runtime LOGIN and an unprivileged NOLOGIN function owner")
        cursor.execute(
            "SELECT EXISTS (SELECT 1 FROM pg_auth_members WHERE member IN (%s::regrole, %s::regrole)), "
            "EXISTS (SELECT 1 FROM pg_class WHERE oid = ANY (ARRAY[%s::regclass,%s::regclass,%s::regclass,%s::regclass]) "
            "AND relowner IN (%s::regrole,%s::regrole)), "
            "has_schema_privilege(%s, 'public', 'CREATE') OR has_schema_privilege(%s, 'public', 'CREATE')",
            [runtime, function_owner, ATTEMPT, OUTBOX, OBSERVATION, GATE, runtime, function_owner, runtime, function_owner],
        )
        if any(cursor.fetchone()):
            raise CommandError("Payment roles must have no membership, protected table ownership or public schema CREATE")

    @staticmethod
    def _check_runtime_privileges(cursor, runtime):
        cursor.execute(
            "SELECT has_any_column_privilege(%s, %s, 'UPDATE, INSERT') OR "
            "has_table_privilege(%s, %s, 'DELETE, TRUNCATE'), "
            "has_table_privilege(%s, %s, 'INSERT, UPDATE, DELETE, TRUNCATE') OR "
            "has_table_privilege(%s, %s, 'INSERT, UPDATE, DELETE, TRUNCATE')",
            [runtime, ATTEMPT, runtime, ATTEMPT, runtime, OBSERVATION, runtime, GATE],
        )
        if any(cursor.fetchone()):
            raise CommandError("Runtime already has privileges on protected columns or tables")
