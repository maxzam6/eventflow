from django.db import migrations


SQL = """
CREATE FUNCTION public.payments_confirm_emulator_not_accepted(
    attempt_uuid uuid, owned_token uuid, provider_decided_at timestamptz
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    attempt public.payments_paymentattempt%ROWTYPE;
    checked_at timestamptz;
    query_owned boolean;
BEGIN
    SELECT * INTO attempt FROM public.payments_paymentattempt WHERE id = attempt_uuid FOR NO KEY UPDATE;
    checked_at := clock_timestamp();
    IF NOT FOUND OR owned_token IS NULL OR attempt.provider <> 'eventflow-emulator'
       OR attempt.status NOT IN ('DISPATCHING', 'UNKNOWN')
       OR attempt.provider_account_ref_id IS NULL OR attempt.provider_dispatch_started_at IS NULL
       OR attempt.provider_payment_id IS NOT NULL
       OR (isfinite(provider_decided_at) AND provider_decided_at >= attempt.provider_acceptance_deadline) IS NOT TRUE
       OR EXISTS (SELECT 1 FROM public.payments_paymentcaptureobservation WHERE payment_attempt_id = attempt.id)
    THEN
        RETURN false;
    END IF;

    query_owned := (attempt.reconciliation_lease_token = owned_token
                    AND attempt.reconciliation_lease_until > checked_at) IS TRUE;
    IF NOT query_owned AND (attempt.dispatch_lease_token = owned_token
                           AND attempt.dispatch_lease_until > checked_at) IS NOT TRUE THEN
        RETURN false;
    END IF;

    UPDATE public.payments_paymentattempt SET
        status = 'FAILED', failed_at = checked_at, updated_at = checked_at,
        failure_code = 'EMULATOR_NOT_ACCEPTED_DEADLINE', last_provider_status = 'EMULATOR_NOT_ACCEPTED_DEADLINE',
        next_reconcile_at = NULL,
        last_reconciled_at = CASE WHEN query_owned THEN checked_at ELSE attempt.last_reconciled_at END,
        dispatch_lease_token = NULL, dispatch_lease_until = NULL,
        reconciliation_lease_token = NULL, reconciliation_lease_until = NULL
    WHERE id = attempt.id;
    RETURN true;
END;
$$;

REVOKE ALL ON FUNCTION public.payments_confirm_emulator_not_accepted(uuid, uuid, timestamptz) FROM PUBLIC;
"""


class Migration(migrations.Migration):
    dependencies = [("payments", "0008_emulator_lease_and_unsent_closure")]
    operations = [
        migrations.RunSQL(
            SQL, "DROP FUNCTION public.payments_confirm_emulator_not_accepted(uuid, uuid, timestamptz);",
        ),
    ]
