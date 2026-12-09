from django.db import migrations, models


SQL = """
CREATE FUNCTION public.payments_m2_cohort_guard() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    parent_protocol text;
    parent_generation uuid;
BEGIN
    IF TG_OP = 'UPDATE' AND NEW.payment_protocol IS DISTINCT FROM OLD.payment_protocol THEN
        RAISE EXCEPTION 'Payment attempt cohort is immutable'
            USING ERRCODE = '23514', CONSTRAINT = 'payments_m2_cohort_immutable';
    END IF;
    IF TG_OP = 'UPDATE' AND NEW.payment_protocol IS NULL THEN
        RETURN NEW;
    END IF;
    SELECT o.payment_protocol, q.writer_generation INTO parent_protocol, parent_generation
    FROM public.orders_order o JOIN public.inventory_reservation r ON r.id = o.reservation_id
        JOIN public.inventory_inventoryrequest q ON q.request_id = r.request_id
    WHERE o.order_id = NEW.order_id AND r.id = NEW.reservation_id;
    IF parent_protocol IS DISTINCT FROM NEW.payment_protocol THEN
        RAISE EXCEPTION 'Payment attempt must inherit its order cohort'
            USING ERRCODE = '23514', CONSTRAINT = 'payments_m2_cohort_protocol';
    END IF;
    IF NEW.payment_protocol = 'M2' THEN
        PERFORM public.inventory_check_m2_writer(parent_generation);
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER payments_m2_cohort_guard BEFORE INSERT OR UPDATE ON public.payments_paymentattempt
FOR EACH ROW EXECUTE FUNCTION public.payments_m2_cohort_guard();
"""


class Migration(migrations.Migration):
    dependencies = [("payments", "0009_emulator_not_accepted"), ("orders", "0006_m2_cohort")]
    operations = [
        migrations.AddField("paymentattempt", "payment_protocol", models.CharField(max_length=2, null=True, editable=False)),
        migrations.RunSQL(
            SQL, """DROP TRIGGER payments_m2_cohort_guard ON public.payments_paymentattempt;
                    DROP FUNCTION public.payments_m2_cohort_guard();""",
        ),
    ]
