"""Shared PostgreSQL privilege checks for payment worker provisioning and startup."""

from django.conf import settings
from django.db import connection


FUNCTIONS = (
    "public.payments_authorize_emulator_send(uuid, uuid, bigint, text, text, text)",
    "public.payments_lock_emulator_hold(uuid)",
    "public.payments_observe_emulator_capture(uuid, text)",
    "public.payments_finish_emulator_execution(uuid, uuid, text, text, double precision)",
    "public.payments_claim_emulator_execution(uuid, integer)",
    "public.payments_close_unsent_emulator_attempt(uuid, uuid)",
    "public.payments_confirm_emulator_not_accepted(uuid, uuid, timestamptz)",
    "public.payments_record_m2_capture(uuid, text)",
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
COHORT = "public.inventory_inventorym2gate"
CAPTURE_CONFLICT = "public.payments_paymentcaptureconflict"
RUNTIME_READS = (ATTEMPT, OUTBOX, ACCOUNT, CONTROL, HOLD, REQUEST, OBSERVATION, COHORT, CAPTURE_CONFLICT)
PROTECTED_TABLES = (
    *RUNTIME_READS, GATE, ORDER, RELEASE, EXPIRY, "public.django_migrations",
    "public.payments_paymentcollectionevidence", "public.payments_paymentsuccessintent",
    "public.payments_paymentreceiptverification",
)
OUTBOX_UPDATES = (
    "status", "publish_attempts", "next_attempt_at", "publish_lease_until",
    "publish_lease_token", "published_at", "last_error", "updated_at",
)


def role_boundary_error(cursor, role):
    cursor.execute(
        """
        SELECT rolsuper OR rolcreatedb OR rolcreaterole OR rolbypassrls OR rolreplication,
               EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members WHERE member = r.oid),
               has_database_privilege(r.oid, current_database(), 'CREATE') OR EXISTS (
                   SELECT 1 FROM pg_catalog.pg_namespace n
                   WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
                     AND has_schema_privilege(r.oid, n.oid, 'CREATE')
               ),
               EXISTS (
                   SELECT 1 FROM pg_catalog.pg_class
                   WHERE relowner = r.oid AND oid = ANY (%s::regclass[])
               )
        FROM pg_catalog.pg_roles r WHERE rolname = %s
        """,
        [list(PROTECTED_TABLES), role],
    )
    row = cursor.fetchone()
    if row is None:
        return "database role does not exist"
    privileged, member, schema_create, owner = row
    if privileged or member or schema_create or owner:
        return "role has elevated attributes, role membership, DDL rights or protected table ownership"
    return None


def runtime_privilege_error(cursor, runtime):
    cursor.execute(
        """
        SELECT t.oid::regclass::text
        FROM pg_catalog.pg_class t
        WHERE t.oid = ANY (%s::regclass[])
          AND (
            has_table_privilege(%s, t.oid,
                'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN, SELECT WITH GRANT OPTION')
            OR EXISTS (
                SELECT 1 FROM pg_catalog.pg_attribute a
                WHERE a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
                  AND (
                    has_column_privilege(%s, t.oid, a.attnum,
                                         'INSERT, REFERENCES, UPDATE WITH GRANT OPTION, SELECT WITH GRANT OPTION')
                    OR (
                        has_column_privilege(%s, t.oid, a.attnum, 'UPDATE')
                        AND NOT (t.oid = %s::regclass AND a.attname = ANY (%s))
                    )
                  )
            )
          )
        ORDER BY t.oid::regclass::text LIMIT 1
        """,
        [list(PROTECTED_TABLES), runtime, runtime, runtime, OUTBOX, list(OUTBOX_UPDATES)],
    )
    forbidden = cursor.fetchone()
    if forbidden:
        return f"Runtime has forbidden effective privileges on {forbidden[0]}"
    cursor.execute(
        """
        SELECT
            EXISTS (SELECT 1 FROM unnest(%s::regclass[]) AS t
                    WHERE NOT has_table_privilege(%s, t, 'SELECT')),
            EXISTS (SELECT 1 FROM unnest(%s::text[]) AS col
                    WHERE NOT has_column_privilege(%s, %s, col, 'UPDATE'))
        """,
        [list(RUNTIME_READS), runtime, list(OUTBOX_UPDATES), runtime, OUTBOX],
    )
    if any(cursor.fetchone()):
        return "Runtime is missing required table privileges"
    return controlled_function_error(cursor, runtime)


def controlled_function_error(cursor, runtime):
    cursor.execute(
        """
        SELECT owner.rolname, owner.rolcanlogin, bool_and(
            p.prosecdef AND p.proconfig IS NOT DISTINCT FROM ARRAY['search_path=pg_catalog, pg_temp']
            AND has_function_privilege(%s, p.oid, 'EXECUTE')
            AND NOT EXISTS (
                SELECT 1 FROM pg_catalog.aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) a
                WHERE a.privilege_type = 'EXECUTE'
                  AND a.grantee <> p.proowner
                  AND (a.grantee <> %s::regrole OR a.is_grantable)
            )
        )
        FROM pg_catalog.pg_proc p
        JOIN pg_catalog.pg_roles owner ON owner.oid = p.proowner
        WHERE p.oid = ANY (%s::regprocedure[])
        GROUP BY owner.oid, owner.rolname, owner.rolcanlogin
        """,
        [runtime, runtime, list(FUNCTIONS)],
    )
    owners = cursor.fetchall()
    if len(owners) != 1:
        return "Controlled payment functions must have one dedicated owner"
    owner, can_login, valid = owners[0]
    if can_login or owner == runtime or role_boundary_error(cursor, owner):
        return "Controlled payment functions require a separate least-privilege NOLOGIN owner"
    if not valid:
        return "Controlled payment functions have unexpected execution or search_path metadata"
    return None


def require_payment_worker_role():
    expected = settings.PAYMENT_WORKER_DB_ROLE
    if not expected:
        raise RuntimeError("Configure PAYMENT_WORKER_DB_ROLE for the Emulator worker")
    with connection.cursor() as cursor:
        cursor.execute("SELECT session_user, current_user")
        session, current = cursor.fetchone()
        if session != expected or current != expected:
            raise RuntimeError("Payment worker session and current user must match PAYMENT_WORKER_DB_ROLE")
        error = role_boundary_error(cursor, expected) or runtime_privilege_error(cursor, expected)
    if error:
        raise RuntimeError(f"Payment worker least-privilege check failed: {error}")
    return session, current
