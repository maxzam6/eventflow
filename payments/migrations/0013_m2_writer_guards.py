from django.db import migrations


SQL = """
CREATE FUNCTION public.payments_m2_observation_lock() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    hold_id uuid;
    protocol text;
    generation uuid;
BEGIN
    PERFORM pg_advisory_xact_lock_shared(76236848713302);
    SELECT a.reservation_id, a.payment_protocol, q.writer_generation
      INTO hold_id, protocol, generation FROM public.payments_paymentattempt a
      JOIN public.inventory_reservation r ON r.id = a.reservation_id
      JOIN public.inventory_inventoryrequest q ON q.request_id = r.request_id
      WHERE a.id = NEW.payment_attempt_id;
    IF NOT FOUND THEN
        RETURN NEW;
    END IF;
    PERFORM 1 FROM public.inventory_reservation WHERE id = hold_id FOR NO KEY UPDATE;
    IF protocol = 'M2' THEN
        PERFORM public.inventory_check_m2_writer(generation);
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER payment_m2_capture_lock BEFORE INSERT ON public.payments_paymentcaptureobservation
FOR EACH ROW EXECUTE FUNCTION public.payments_m2_observation_lock();
CREATE TRIGGER payment_m2_conflict_lock BEFORE INSERT ON public.payments_paymentcaptureconflict
FOR EACH ROW EXECUTE FUNCTION public.payments_m2_observation_lock();

CREATE FUNCTION public.payments_m2_block_new_send() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND (OLD.provider_dispatch_started_at IS NOT NULL OR NEW.provider_dispatch_started_at IS NULL) THEN
        RETURN NEW;
    END IF;
    PERFORM 1 FROM public.inventory_reservation WHERE id = NEW.reservation_id FOR NO KEY UPDATE;
    IF EXISTS (
        SELECT 1 FROM public.payments_paymentattempt a
        JOIN public.payments_paymentcaptureobservation c ON c.payment_attempt_id = a.id
        WHERE a.reservation_id = NEW.reservation_id AND a.id <> NEW.id
    ) OR EXISTS (
        SELECT 1 FROM public.payments_paymentattempt a
        JOIN public.payments_paymentcaptureconflict c ON c.payment_attempt_id = a.id
        WHERE a.reservation_id = NEW.reservation_id AND a.id <> NEW.id
    ) THEN
        RAISE EXCEPTION 'Unresolved capture blocks a new attempt or send'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_m2_unresolved_capture';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER payment_m2_capture_blocks_send BEFORE INSERT OR UPDATE OF provider_dispatch_started_at
ON public.payments_paymentattempt FOR EACH ROW EXECUTE FUNCTION public.payments_m2_block_new_send();

CREATE FUNCTION public.inventory_m2_competitor_guard() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    hold_id uuid;
    protocol text;
    generation uuid;
BEGIN
    IF TG_TABLE_NAME = 'orders_orderreleaseintent' THEN
        SELECT reservation_id INTO hold_id FROM public.orders_order WHERE order_id = NEW.order_id;
    ELSE
        hold_id := NEW.reservation_id;
    END IF;
    SELECT r.payment_protocol, q.writer_generation INTO protocol, generation
    FROM public.inventory_reservation r JOIN public.inventory_inventoryrequest q ON q.request_id = r.request_id
    WHERE r.id = hold_id;
    IF protocol IS DISTINCT FROM 'M2' THEN
        RETURN NEW;
    END IF;
    PERFORM 1 FROM public.inventory_reservation WHERE id = hold_id FOR NO KEY UPDATE;
    PERFORM public.inventory_check_m2_writer(generation);
    IF NEW.status IN ('DISPATCHING','APPLIED') AND EXISTS (
        SELECT 1 FROM public.payments_paymentsuccessintent
        WHERE reservation_id = hold_id AND status IN ('DISPATCHING', 'APPLIED')
    ) THEN
        RAISE EXCEPTION 'Committed M2 authorization owns the reservation'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_m2_competing_intent';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inventory_m2_expiry_competitor BEFORE INSERT OR UPDATE ON public.inventory_reservationexpiryintent
FOR EACH ROW EXECUTE FUNCTION public.inventory_m2_competitor_guard();
CREATE TRIGGER inventory_m2_release_competitor BEFORE INSERT OR UPDATE ON public.orders_orderreleaseintent
FOR EACH ROW EXECUTE FUNCTION public.inventory_m2_competitor_guard();
"""

REVERSE = """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.inventory_inventoryrequest WHERE payment_protocol = 'M2') THEN
        RAISE EXCEPTION 'Do not remove M2 safeguards while cohort records exist';
    END IF;
END;
$$;
DROP TRIGGER inventory_m2_release_competitor ON public.orders_orderreleaseintent;
DROP TRIGGER inventory_m2_expiry_competitor ON public.inventory_reservationexpiryintent;
DROP FUNCTION public.inventory_m2_competitor_guard();
DROP TRIGGER payment_m2_capture_blocks_send ON public.payments_paymentattempt;
DROP FUNCTION public.payments_m2_block_new_send();
DROP TRIGGER payment_m2_conflict_lock ON public.payments_paymentcaptureconflict;
DROP TRIGGER payment_m2_capture_lock ON public.payments_paymentcaptureobservation;
DROP FUNCTION public.payments_m2_observation_lock();
"""


class Migration(migrations.Migration):
    dependencies = [("payments", "0012_m2_integrity")]
    operations = [migrations.RunSQL(SQL, REVERSE)]
