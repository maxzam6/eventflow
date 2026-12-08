from django.db import migrations


SQL = """
CREATE FUNCTION public.payments_claim_emulator_execution(attempt_uuid uuid, lease_seconds integer)
RETURNS uuid LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    attempt public.payments_paymentattempt%ROWTYPE;
    checked_at timestamptz;
    new_token uuid;
    lease_until timestamptz;
BEGIN
    IF lease_seconds IS NULL OR lease_seconds <= 0 THEN
        RETURN NULL;
    END IF;
    PERFORM pg_advisory_xact_lock_shared(76236848713302);
    SELECT * INTO attempt FROM public.payments_paymentattempt WHERE id = attempt_uuid FOR NO KEY UPDATE;
    IF NOT FOUND OR attempt.provider <> 'eventflow-emulator'
       OR (attempt.status <> 'DISPATCHING'
           AND (attempt.status <> 'UNKNOWN' OR attempt.provider_dispatch_started_at IS NULL))
    THEN
        RETURN NULL;
    END IF;
    checked_at := clock_timestamp();
    IF attempt.dispatch_lease_until > checked_at OR attempt.reconciliation_lease_until > checked_at
       OR (attempt.provider_dispatch_started_at IS NOT NULL AND attempt.next_reconcile_at > checked_at)
    THEN
        RETURN NULL;
    END IF;

    new_token := gen_random_uuid();
    lease_until := checked_at + make_interval(secs => lease_seconds);
    IF attempt.provider_dispatch_started_at IS NULL THEN
        UPDATE public.payments_paymentattempt SET
            dispatch_lease_token = new_token, dispatch_lease_until = lease_until,
            reconciliation_lease_token = NULL, reconciliation_lease_until = NULL,
            dispatch_attempts = dispatch_attempts + 1, updated_at = checked_at
        WHERE id = attempt.id;
    ELSE
        UPDATE public.payments_paymentattempt SET
            dispatch_lease_token = NULL, dispatch_lease_until = NULL,
            reconciliation_lease_token = new_token, reconciliation_lease_until = lease_until,
            reconciliation_attempts = reconciliation_attempts + 1, updated_at = checked_at
        WHERE id = attempt.id;
    END IF;
    RETURN new_token;
END;
$$;

CREATE FUNCTION public.payments_close_unsent_emulator_attempt(attempt_uuid uuid, owned_token uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    attempt public.payments_paymentattempt%ROWTYPE;
    reservation public.inventory_reservation%ROWTYPE;
    owning_order public.orders_order%ROWTYPE;
    checked_at timestamptz;
BEGIN
    IF NOT public.payments_lock_emulator_hold(attempt_uuid) THEN
        RETURN false;
    END IF;
    SELECT * INTO attempt FROM public.payments_paymentattempt WHERE id = attempt_uuid FOR NO KEY UPDATE;
    SELECT * INTO reservation FROM public.inventory_reservation WHERE id = attempt.reservation_id;
    SELECT * INTO owning_order FROM public.orders_order WHERE order_id = attempt.order_id;
    checked_at := clock_timestamp();

    IF attempt.status <> 'DISPATCHING' OR attempt.provider_dispatch_started_at IS NOT NULL
       OR attempt.provider_payment_id IS NOT NULL OR owned_token IS NULL
       OR attempt.dispatch_lease_token IS DISTINCT FROM owned_token
       OR (attempt.dispatch_lease_until > checked_at) IS NOT TRUE
       OR (checked_at >= LEAST(owning_order.expires_at, reservation.expires_at)) IS NOT TRUE
    THEN
        RETURN false;
    END IF;

    UPDATE public.payments_paymentattempt SET
        status = 'FAILED', failed_at = checked_at, updated_at = checked_at,
        failure_code = 'LOCAL_NOT_SENT_DEADLINE', last_provider_status = 'LOCAL_NOT_SENT_DEADLINE',
        dispatch_lease_token = NULL, dispatch_lease_until = NULL, next_reconcile_at = NULL
    WHERE id = attempt.id;

    -- The expiry flow owns the reservation and the inventory. Only close an
    -- order that it already put into RECONCILING and no payment still blocks.
    IF reservation.status = 'EXPIRED' AND NOT EXISTS (
        SELECT 1 FROM public.payments_paymentattempt
        WHERE reservation_id = reservation.id AND status <> 'FAILED'
    ) THEN
        UPDATE public.orders_order SET status = 'EXPIRED', updated_at = checked_at
        WHERE order_id = owning_order.order_id AND status = 'RECONCILING' AND paid_at IS NULL;
    END IF;
    RETURN true;
END;
$$;

REVOKE ALL ON FUNCTION public.payments_claim_emulator_execution(uuid, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION public.payments_close_unsent_emulator_attempt(uuid, uuid) FROM PUBLIC;
"""

REVERSE_SQL = """
DROP FUNCTION public.payments_close_unsent_emulator_attempt(uuid, uuid);
DROP FUNCTION public.payments_claim_emulator_execution(uuid, integer);
"""


class Migration(migrations.Migration):
    dependencies = [("payments", "0007_emulator_capture_and_redelivery")]
    operations = [migrations.RunSQL(SQL, REVERSE_SQL)]
