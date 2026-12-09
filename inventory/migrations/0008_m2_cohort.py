from django.db import migrations, models


SQL = """
CREATE FUNCTION public.inventory_check_m2_writer(expected uuid, required_role text DEFAULT NULL)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cohort public.inventory_inventorym2gate%ROWTYPE;
BEGIN
    PERFORM pg_advisory_xact_lock_shared(76236848713303);
    SELECT * INTO cohort FROM public.inventory_inventorym2gate WHERE id = 1;
    IF NOT FOUND OR expected IS DISTINCT FROM cohort.generation
       OR NOT (session_user IN (cohort.writer_role, cohort.payment_role, cohort.verifier_role))
       OR (required_role = 'create' AND (session_user <> cohort.writer_role OR NOT cohort.accepting))
       OR (required_role = 'payment' AND session_user <> cohort.payment_role)
       OR (required_role = 'verify' AND session_user <> cohort.verifier_role)
    THEN
        RAISE EXCEPTION 'M2 writer and generation are not authorized' USING ERRCODE = '42501';
    END IF;
END;
$$;

CREATE FUNCTION public.inventory_m2_gate_change() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(76236848713303);
    IF TG_OP = 'DELETE' OR (TG_OP = 'UPDATE' AND
       ROW(NEW.generation, NEW.writer_role, NEW.payment_role, NEW.verifier_role, NEW.redis_writer)
       IS DISTINCT FROM
       ROW(OLD.generation, OLD.writer_role, OLD.payment_role, OLD.verifier_role, OLD.redis_writer)) THEN
        RAISE EXCEPTION 'M2 generation and role bindings cannot change in place'
            USING ERRCODE = '23514', CONSTRAINT = 'inventory_m2_gate_immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inventory_m2_gate_guard BEFORE UPDATE OR DELETE ON public.inventory_inventorym2gate
FOR EACH ROW EXECUTE FUNCTION public.inventory_m2_gate_change();

CREATE FUNCTION public.inventory_m2_request_guard() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.payment_protocol = 'M2' THEN
            RAISE EXCEPTION 'An M2 request anchor cannot be deleted'
                USING ERRCODE = '23514', CONSTRAINT = 'inventory_m2_request_immutable';
        END IF;
        RETURN OLD;
    END IF;
    IF TG_OP = 'UPDATE' AND ROW(NEW.payment_protocol, NEW.writer_generation)
         IS DISTINCT FROM ROW(OLD.payment_protocol, OLD.writer_generation) THEN
        RAISE EXCEPTION 'Inventory request cohort is immutable'
            USING ERRCODE = '23514', CONSTRAINT = 'inventory_m2_request_immutable';
    END IF;
    IF NEW.payment_protocol IS NULL AND NEW.writer_generation IS NULL THEN
        RETURN NEW;
    END IF;
    IF NEW.payment_protocol IS DISTINCT FROM 'M2' OR NEW.writer_generation IS NULL THEN
        RAISE EXCEPTION 'Invalid M2 cohort identity' USING ERRCODE = '23514', CONSTRAINT = 'inventory_m2_request_protocol';
    END IF;
    PERFORM public.inventory_check_m2_writer(NEW.writer_generation,
        CASE WHEN TG_OP = 'INSERT' THEN 'create' ELSE NULL END);
    RETURN NEW;
END;
$$;
CREATE TRIGGER inventory_m2_request_guard BEFORE INSERT OR UPDATE OR DELETE ON public.inventory_inventoryrequest
FOR EACH ROW EXECUTE FUNCTION public.inventory_m2_request_guard();

CREATE FUNCTION public.inventory_m2_reservation_guard() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    parent_protocol text;
    parent_generation uuid;
BEGIN
    IF TG_OP = 'UPDATE' AND ROW(NEW.payment_protocol, NEW.request_id)
         IS DISTINCT FROM ROW(OLD.payment_protocol, OLD.request_id)
       AND (NEW.payment_protocol IS NOT NULL OR OLD.payment_protocol IS NOT NULL) THEN
        RAISE EXCEPTION 'Reservation cohort is immutable'
            USING ERRCODE = '23514', CONSTRAINT = 'inventory_m2_reservation_immutable';
    END IF;
    SELECT payment_protocol, writer_generation INTO parent_protocol, parent_generation
    FROM public.inventory_inventoryrequest WHERE request_id = NEW.request_id;
    IF parent_protocol IS DISTINCT FROM NEW.payment_protocol THEN
        RAISE EXCEPTION 'Reservation must inherit its request cohort'
            USING ERRCODE = '23514', CONSTRAINT = 'inventory_m2_reservation_protocol';
    END IF;
    IF NEW.payment_protocol = 'M2' THEN
        PERFORM public.inventory_check_m2_writer(parent_generation);
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inventory_m2_reservation_guard BEFORE INSERT OR UPDATE ON public.inventory_reservation
FOR EACH ROW EXECUTE FUNCTION public.inventory_m2_reservation_guard();
"""

REVERSE = """
DROP TRIGGER inventory_m2_reservation_guard ON public.inventory_reservation;
DROP FUNCTION public.inventory_m2_reservation_guard();
DROP TRIGGER inventory_m2_request_guard ON public.inventory_inventoryrequest;
DROP FUNCTION public.inventory_m2_request_guard();
DROP TRIGGER inventory_m2_gate_guard ON public.inventory_inventorym2gate;
DROP FUNCTION public.inventory_m2_gate_change();
DROP FUNCTION public.inventory_check_m2_writer(uuid, text);
"""


class Migration(migrations.Migration):
    dependencies = [("inventory", "0007_expiry_intent_pending_index")]
    operations = [
        migrations.CreateModel(
            name="InventoryM2Gate",
            fields=[
                ("id", models.PositiveSmallIntegerField(default=1, editable=False, primary_key=True, serialize=False)),
                ("accepting", models.BooleanField(default=False)),
                ("generation", models.UUIDField()),
                ("writer_role", models.CharField(max_length=63)),
                ("payment_role", models.CharField(max_length=63)),
                ("verifier_role", models.CharField(max_length=63)),
                ("redis_writer", models.CharField(max_length=63)),
                ("rollout_digest", models.CharField(max_length=64)),
            ],
            options={"constraints": [models.CheckConstraint(condition=models.Q(pk=1), name="inventory_m2_gate_singleton")]},
        ),
        migrations.AddField("inventoryrequest", "payment_protocol", models.CharField(max_length=2, null=True, editable=False)),
        migrations.AddField("inventoryrequest", "writer_generation", models.UUIDField(null=True, editable=False)),
        migrations.AddField("reservation", "payment_protocol", models.CharField(max_length=2, null=True, editable=False)),
        migrations.RunSQL(SQL, REVERSE),
    ]
