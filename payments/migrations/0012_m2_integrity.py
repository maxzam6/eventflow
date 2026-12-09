from django.db import migrations


SQL = """
ALTER TABLE public.payments_paymentsuccessintent ADD CONSTRAINT payment_m2_attempt_identity
    FOREIGN KEY (payment_attempt_id, order_id, reservation_id)
    REFERENCES public.payments_paymentattempt (id, order_id, reservation_id);
ALTER TABLE public.payments_paymentreceiptverification ADD CONSTRAINT payment_m2_receipt_authorization
    FOREIGN KEY (operation_id, reservation_id)
    REFERENCES public.payments_paymentsuccessintent (operation_id, reservation_id);

CREATE FUNCTION public.payments_m2_intent_guard() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    hold public.inventory_reservation%ROWTYPE;
    sale public.orders_order%ROWTYPE;
    generation uuid;
    checked_us bigint;
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'M2 success intent cannot be deleted' USING ERRCODE = '23514';
    END IF;
    SELECT * INTO hold FROM public.inventory_reservation WHERE id = NEW.reservation_id;
    SELECT * INTO sale FROM public.orders_order WHERE order_id = NEW.order_id;
    SELECT writer_generation INTO generation FROM public.inventory_inventoryrequest WHERE request_id = hold.request_id;
    PERFORM public.inventory_check_m2_writer(generation, 'verify');
    IF TG_OP = 'INSERT' THEN
        IF NEW.status <> 'PREPARED' THEN
            RAISE EXCEPTION 'M2 success intent must begin PREPARED' USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;
    IF ROW(OLD.id, OLD.payment_attempt_id, OLD.order_id, OLD.reservation_id, OLD.collection_evidence_id, OLD.created_at)
       IS DISTINCT FROM ROW(NEW.id, NEW.payment_attempt_id, NEW.order_id, NEW.reservation_id,
                            NEW.collection_evidence_id, NEW.created_at)
       OR (OLD.status <> 'PREPARED' AND ROW(OLD.operation_id, OLD.authorization, OLD.authorizing_xid)
           IS DISTINCT FROM ROW(NEW.operation_id, NEW.authorization, NEW.authorizing_xid))
       OR (OLD.applied_receipt_id IS NOT NULL AND OLD.applied_receipt_id IS DISTINCT FROM NEW.applied_receipt_id)
       OR (OLD.guard_cleared_at IS NOT NULL AND OLD.guard_cleared_at IS DISTINCT FROM NEW.guard_cleared_at)
       OR (NEW.guard_cleared_at IS NOT NULL AND NEW.status <> 'APPLIED')
       OR (OLD.status = 'PREPARED' AND NEW.status NOT IN ('PREPARED', 'DISPATCHING', 'COMPENSATION_REQUIRED'))
       OR (OLD.status = 'DISPATCHING' AND NEW.status NOT IN ('DISPATCHING', 'APPLIED'))
       OR (OLD.status IN ('APPLIED', 'COMPENSATION_REQUIRED') AND NEW.status <> OLD.status)
    THEN
        RAISE EXCEPTION 'Invalid M2 success intent change' USING ERRCODE = '23514';
    END IF;
    IF OLD.status = 'PREPARED' AND NEW.status = 'DISPATCHING' THEN
        NEW.authorizing_xid := pg_current_xact_id()::text;
        IF (jsonb_typeof(NEW.authorization) = 'object'
            AND NEW.authorization->>'generation' = generation::text
            AND NEW.authorization->>'reservation_id' = hold.id::text
            AND (NEW.authorization->>'quantity')::integer = hold.quantity
            AND (NEW.authorization->>'expires_at_ms')::bigint = floor(extract(epoch FROM hold.expires_at) * 1000)
            AND (NEW.authorization->>'order_deadline_us')::bigint = floor(extract(epoch FROM sale.expires_at) * 1000000)
            AND (NEW.authorization->>'redis_sample_ms')::bigint <
                floor(extract(epoch FROM LEAST(hold.expires_at, sale.expires_at)) * 1000)
            AND (NEW.authorization->>'pg_sample_us')::bigint <
                floor(extract(epoch FROM LEAST(hold.expires_at, sale.expires_at)) * 1000000)
            AND NEW.authorization->>'namespace' <> '' AND NEW.authorization->>'redis_run_id' ~ '^[0-9a-f]{40}$') IS NOT TRUE
        THEN
            RAISE EXCEPTION 'Incomplete or inconsistent consumption authorization' USING ERRCODE = '23514';
        END IF;
        checked_us := floor(extract(epoch FROM clock_timestamp()) * 1000000);
        IF (checked_us BETWEEN (NEW.authorization->>'pg_sample_us')::bigint
                           AND (NEW.authorization->>'write_not_after_us')::bigint) IS NOT TRUE THEN
            RAISE EXCEPTION 'M2 clock samples are stale at the database write boundary'
                USING ERRCODE = '23514', CONSTRAINT = 'payment_m2_clock_window';
        END IF;
    END IF;
    IF OLD.status = 'DISPATCHING' AND NEW.status = 'APPLIED'
       AND OLD.authorizing_xid = pg_current_xact_id()::text THEN
        RAISE EXCEPTION 'Consumption requires a previously committed authorization' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER payment_m2_intent_guard
BEFORE INSERT OR UPDATE OR DELETE ON public.payments_paymentsuccessintent
FOR EACH ROW EXECUTE FUNCTION public.payments_m2_intent_guard();
CREATE TRIGGER payment_m2_evidence_immutable
BEFORE UPDATE OR DELETE ON public.payments_paymentcollectionevidence
FOR EACH ROW EXECUTE FUNCTION public.payments_guard_observation();
CREATE TRIGGER payment_m2_receipt_immutable
BEFORE UPDATE OR DELETE ON public.payments_paymentreceiptverification
FOR EACH ROW EXECUTE FUNCTION public.payments_guard_observation();
CREATE TRIGGER payment_m2_conflict_immutable
BEFORE UPDATE OR DELETE ON public.payments_paymentcaptureconflict
FOR EACH ROW EXECUTE FUNCTION public.payments_guard_observation();

CREATE FUNCTION public.payments_m2_check_ledger() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    rid uuid;
BEGIN
    IF TG_TABLE_NAME = 'inventory_reservation' THEN
        rid := NEW.id;
    ELSE
        rid := NEW.reservation_id;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM public.inventory_reservation WHERE id = rid AND payment_protocol = 'M2') THEN
        RETURN NULL;
    END IF;
    IF EXISTS (
        SELECT 1 FROM public.payments_paymentattempt a
        WHERE a.reservation_id = rid AND a.status = 'SUCCEEDED'
          AND NOT EXISTS (SELECT 1 FROM public.payments_paymentsuccessintent i WHERE i.payment_attempt_id = a.id)
    ) OR EXISTS (
        SELECT 1 FROM public.orders_order o
        WHERE o.reservation_id = rid AND (o.status = 'PAID' OR o.paid_at IS NOT NULL)
          AND NOT EXISTS (SELECT 1 FROM public.payments_paymentsuccessintent i WHERE i.order_id = o.order_id AND i.status = 'APPLIED')
    ) OR EXISTS (
        SELECT 1 FROM public.inventory_reservation r
        WHERE r.id = rid AND r.status = 'CONSUMED'
          AND NOT EXISTS (SELECT 1 FROM public.payments_paymentsuccessintent i WHERE i.reservation_id = rid AND i.status = 'APPLIED')
    ) OR EXISTS (
        SELECT 1 FROM public.payments_paymentsuccessintent i
        JOIN public.payments_paymentattempt a ON a.id = i.payment_attempt_id
        JOIN public.payments_paymentcollectionevidence e ON e.id = i.collection_evidence_id
        JOIN public.payments_paymentcaptureobservation obs ON obs.id = e.observation_id
        JOIN public.orders_order o ON o.order_id = i.order_id
        JOIN public.inventory_reservation r ON r.id = i.reservation_id
        LEFT JOIN public.payments_paymentreceiptverification v ON v.operation_id = i.applied_receipt_id
        WHERE i.reservation_id = rid AND (
            a.payment_protocol IS DISTINCT FROM 'M2' OR a.status <> 'SUCCEEDED'
            OR obs.payment_attempt_id <> a.id OR obs.amount <> a.amount OR obs.currency <> a.currency
            OR e.provider_account_id IS DISTINCT FROM a.provider_account_ref_id
            OR e.provider_account_id <> obs.provider_account_id
            OR e.provider_collection_id IS DISTINCT FROM a.provider_payment_id
            OR e.provider_collection_id <> obs.provider_collection_id
            OR (i.status = 'DISPATCHING' AND (r.status <> 'HELD' OR o.status <> 'PENDING_PAYMENT' OR o.paid_at IS NOT NULL))
            OR (i.status IN ('DISPATCHING', 'APPLIED') AND (
                EXISTS (SELECT 1 FROM public.inventory_reservationexpiryintent x WHERE x.reservation_id = rid
                        AND x.status IN ('DISPATCHING', 'APPLIED'))
                OR EXISTS (SELECT 1 FROM public.orders_orderreleaseintent l
                           JOIN public.orders_order other ON other.order_id = l.order_id
                           WHERE other.reservation_id = rid AND l.status IN ('DISPATCHING', 'APPLIED'))
            ))
            OR (i.status = 'APPLIED' AND (r.status <> 'CONSUMED' OR o.status <> 'PAID' OR o.paid_at IS NULL
                OR v.operation_id IS DISTINCT FROM i.operation_id OR v.reservation_id IS DISTINCT FROM i.reservation_id
                OR v.payload->'authorization' IS DISTINCT FROM i.authorization))
        )
    ) THEN
        RAISE EXCEPTION 'M2 payment and inventory ledgers disagree' USING ERRCODE = '23514', CONSTRAINT = 'payment_m2_ledger';
    END IF;
    RETURN NULL;
END;
$$;

REVOKE ALL ON FUNCTION public.payments_m2_check_ledger() FROM PUBLIC;
CREATE CONSTRAINT TRIGGER payment_m2_intent_ledger AFTER INSERT OR UPDATE ON public.payments_paymentsuccessintent
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.payments_m2_check_ledger();
CREATE CONSTRAINT TRIGGER payment_m2_attempt_ledger AFTER INSERT OR UPDATE ON public.payments_paymentattempt
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.payment_protocol = 'M2')
EXECUTE FUNCTION public.payments_m2_check_ledger();
CREATE CONSTRAINT TRIGGER payment_m2_order_ledger AFTER INSERT OR UPDATE ON public.orders_order
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.payment_protocol = 'M2')
EXECUTE FUNCTION public.payments_m2_check_ledger();
CREATE CONSTRAINT TRIGGER payment_m2_reservation_ledger AFTER INSERT OR UPDATE ON public.inventory_reservation
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.payment_protocol = 'M2')
EXECUTE FUNCTION public.payments_m2_check_ledger();
CREATE CONSTRAINT TRIGGER payment_m2_receipt_ledger AFTER INSERT ON public.payments_paymentreceiptverification
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.payments_m2_check_ledger();

CREATE FUNCTION public.payments_record_m2_capture(attempt_uuid uuid, captured_id text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    attempt public.payments_paymentattempt%ROWTYPE;
    generation uuid;
BEGIN
    IF captured_id IS NULL OR captured_id !~ '^emu_[0-9a-f]{32}$'
       OR NOT public.payments_lock_emulator_hold(attempt_uuid) THEN
        RETURN false;
    END IF;
    SELECT * INTO attempt FROM public.payments_paymentattempt WHERE id = attempt_uuid FOR NO KEY UPDATE;
    IF attempt.payment_protocol IS DISTINCT FROM 'M2' OR attempt.provider_dispatch_started_at IS NULL
       OR attempt.provider_account_ref_id IS NULL THEN
        RETURN false;
    END IF;
    SELECT q.writer_generation INTO generation
    FROM public.inventory_reservation r JOIN public.inventory_inventoryrequest q ON q.request_id = r.request_id
    WHERE r.id = attempt.reservation_id;
    PERFORM public.inventory_check_m2_writer(generation, 'payment');
    IF NOT (attempt.provider_payment_id IS NOT NULL AND attempt.provider_payment_id <> captured_id) THEN
        INSERT INTO public.payments_paymentcaptureobservation
            (payment_attempt_id, provider_account_id, provider_collection_id, amount, currency, observed_at)
        VALUES (attempt.id, attempt.provider_account_ref_id, captured_id, attempt.amount, attempt.currency, clock_timestamp())
        ON CONFLICT DO NOTHING;
        IF EXISTS (
            SELECT 1 FROM public.payments_paymentcaptureobservation WHERE payment_attempt_id = attempt.id
             AND provider_account_id = attempt.provider_account_ref_id AND provider_collection_id = captured_id
             AND amount = attempt.amount AND currency = attempt.currency
        ) THEN
            RETURN true;
        END IF;
    END IF;
    INSERT INTO public.payments_paymentcaptureconflict
        (payment_attempt_id, provider_account_id, provider_collection_id, observed_at)
    VALUES (attempt.id, attempt.provider_account_ref_id, captured_id, clock_timestamp()) ON CONFLICT DO NOTHING;
    RETURN false;
END;
$$;
REVOKE ALL ON FUNCTION public.payments_record_m2_capture(uuid, text) FROM PUBLIC;

CREATE FUNCTION public.payments_apply_m2_online(intent_uuid uuid, verified_payload jsonb)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    i public.payments_paymentsuccessintent%ROWTYPE;
    checked_at timestamptz;
BEGIN
    PERFORM pg_advisory_xact_lock_shared(76236848713302);
    SELECT * INTO i FROM public.payments_paymentsuccessintent WHERE id = intent_uuid;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    PERFORM 1 FROM public.inventory_reservation WHERE id = i.reservation_id FOR NO KEY UPDATE;
    PERFORM 1 FROM public.orders_order WHERE order_id = i.order_id FOR NO KEY UPDATE;
    PERFORM 1 FROM public.payments_paymentattempt WHERE id = i.payment_attempt_id AND status = 'SUCCEEDED' FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    SELECT * INTO i FROM public.payments_paymentsuccessintent WHERE id = intent_uuid FOR NO KEY UPDATE;
    PERFORM public.inventory_check_m2_writer((i.authorization->>'generation')::uuid, 'verify');
    IF (i.status = 'DISPATCHING' AND i.authorizing_xid <> pg_current_xact_id()::text AND i.freeze_reason = ''
        AND verified_payload->'authorization' = i.authorization
        AND verified_payload->>'operation_id' = i.operation_id::text
        AND verified_payload->>'reservation_id' = i.reservation_id::text
        AND verified_payload->>'status' = 'CONSUMED' AND verified_payload->>'source' = 'REDIS_EXECUTION'
        AND verified_payload->>'operation_type' = 'CONSUME'
        AND jsonb_typeof(verified_payload->'executed_at_ms') = 'number'
        AND (verified_payload->>'executed_at_ms')::bigint >= (i.authorization->>'redis_sample_ms')::bigint
        AND NOT EXISTS (SELECT 1 FROM public.payments_paymentcaptureconflict WHERE payment_attempt_id = i.payment_attempt_id)
        AND NOT EXISTS (SELECT 1 FROM public.inventory_inventorycontrol WHERE id = 1 AND writes_paused)) IS NOT TRUE THEN
        RETURN false;
    END IF;
    checked_at := clock_timestamp();
    INSERT INTO public.payments_paymentreceiptverification
      (operation_id, reservation_id, source, canonical_version, payload, payload_hash, executed_at_ms, verified_at)
    VALUES (i.operation_id, i.reservation_id, 'REDIS_EXECUTION', 1, verified_payload,
      encode(sha256(convert_to(verified_payload::text, 'UTF8')), 'hex'),
      (verified_payload->>'executed_at_ms')::bigint, checked_at);
    UPDATE public.inventory_reservation SET status = 'CONSUMED' WHERE id = i.reservation_id;
    UPDATE public.orders_order SET status = 'PAID', paid_at = checked_at, updated_at = checked_at WHERE order_id = i.order_id;
    UPDATE public.payments_paymentsuccessintent SET status = 'APPLIED', applied_receipt_id = i.operation_id WHERE id = i.id;
    RETURN true;
END;
$$;
REVOKE ALL ON FUNCTION public.payments_apply_m2_online(uuid, jsonb) FROM PUBLIC;
"""

REVERSE = """
DROP FUNCTION public.payments_apply_m2_online(uuid, jsonb);
DROP FUNCTION public.payments_record_m2_capture(uuid, text);
DROP TRIGGER payment_m2_receipt_ledger ON public.payments_paymentreceiptverification;
DROP TRIGGER payment_m2_reservation_ledger ON public.inventory_reservation;
DROP TRIGGER payment_m2_order_ledger ON public.orders_order;
DROP TRIGGER payment_m2_attempt_ledger ON public.payments_paymentattempt;
DROP TRIGGER payment_m2_intent_ledger ON public.payments_paymentsuccessintent;
DROP FUNCTION public.payments_m2_check_ledger();
DROP TRIGGER payment_m2_conflict_immutable ON public.payments_paymentcaptureconflict;
DROP TRIGGER payment_m2_receipt_immutable ON public.payments_paymentreceiptverification;
DROP TRIGGER payment_m2_evidence_immutable ON public.payments_paymentcollectionevidence;
DROP TRIGGER payment_m2_intent_guard ON public.payments_paymentsuccessintent;
DROP FUNCTION public.payments_m2_intent_guard();
ALTER TABLE public.payments_paymentreceiptverification DROP CONSTRAINT payment_m2_receipt_authorization;
ALTER TABLE public.payments_paymentsuccessintent DROP CONSTRAINT payment_m2_attempt_identity;
"""


class Migration(migrations.Migration):
    dependencies = [("payments", "0011_m2_ledger")]
    operations = [
        migrations.RunSQL(
            "ALTER TABLE public.payments_paymentattempt ADD CONSTRAINT payment_m2_attempt_key UNIQUE (id, order_id, reservation_id);",
            "ALTER TABLE public.payments_paymentattempt DROP CONSTRAINT payment_m2_attempt_key;",
        ),
        migrations.RunSQL(SQL, REVERSE),
    ]
