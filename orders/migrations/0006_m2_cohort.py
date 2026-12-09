from django.db import migrations, models


SQL = """
CREATE FUNCTION public.orders_m2_cohort_guard() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    parent_protocol text;
    parent_generation uuid;
BEGIN
    IF TG_OP = 'UPDATE' AND NEW.payment_protocol IS DISTINCT FROM OLD.payment_protocol THEN
        RAISE EXCEPTION 'Order cohort is immutable'
            USING ERRCODE = '23514', CONSTRAINT = 'orders_m2_cohort_immutable';
    END IF;
    IF TG_OP = 'UPDATE' AND NEW.payment_protocol IS NULL AND NEW.reservation_id = OLD.reservation_id THEN
        RETURN NEW;
    END IF;
    SELECT r.payment_protocol, q.writer_generation INTO parent_protocol, parent_generation
    FROM public.inventory_reservation r JOIN public.inventory_inventoryrequest q ON q.request_id = r.request_id
    WHERE r.id = NEW.reservation_id;
    IF parent_protocol IS DISTINCT FROM NEW.payment_protocol THEN
        RAISE EXCEPTION 'Order must inherit its reservation cohort'
            USING ERRCODE = '23514', CONSTRAINT = 'orders_m2_cohort_protocol';
    END IF;
    IF NEW.payment_protocol = 'M2' THEN
        PERFORM public.inventory_check_m2_writer(parent_generation);
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER orders_m2_cohort_guard BEFORE INSERT OR UPDATE ON public.orders_order
FOR EACH ROW EXECUTE FUNCTION public.orders_m2_cohort_guard();
"""


class Migration(migrations.Migration):
    dependencies = [
        ("orders", "0005_order_reservation_identity"),
        ("inventory", "0008_m2_cohort"),
    ]
    operations = [
        migrations.AddField("order", "payment_protocol", models.CharField(max_length=2, null=True, editable=False)),
        migrations.RunSQL(
            SQL, """DROP TRIGGER orders_m2_cohort_guard ON public.orders_order;
                    DROP FUNCTION public.orders_m2_cohort_guard();""",
        ),
    ]
