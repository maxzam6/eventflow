from importlib import import_module

from django.db import migrations


previous = import_module("payments.migrations.0003_require_dispatching_initial_status")
PREVIOUS_GUARD = previous.WRITE_GUARD.format(initial_status_guard=previous.REQUIRE_DISPATCHING)

DECLARE = """DECLARE
    held inventory_reservation%ROWTYPE;
    owning_order orders_order%ROWTYPE;
    checked_at timestamptz;
    next_number bigint;
BEGIN
"""

INSERT_GUARD = """
    -- Same shared advisory lock as inventory_transaction(), before any row lock.
    PERFORM pg_advisory_xact_lock_shared(76236848713302);
    IF EXISTS (SELECT 1 FROM inventory_inventorycontrol WHERE id = 1 AND writes_paused) THEN
        RAISE EXCEPTION 'Inventory is paused for recovery'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_inventory_paused';
    END IF;

    SELECT * INTO held FROM inventory_reservation
        WHERE id = NEW.reservation_id FOR NO KEY UPDATE;
    SELECT * INTO owning_order FROM orders_order
        WHERE order_id = NEW.order_id AND reservation_id = NEW.reservation_id FOR NO KEY UPDATE;
    IF NOT FOUND OR held.id IS NULL THEN
        RAISE EXCEPTION 'Payment attempt must reference its order and reservation'
            USING ERRCODE = '23503', CONSTRAINT = 'payment_attempt_order_reservation_fk';
    END IF;
    IF owning_order.status <> 'PENDING_PAYMENT' OR owning_order.paid_at IS NOT NULL THEN
        RAISE EXCEPTION 'Order is not eligible for payment'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_order_ineligible';
    END IF;
    IF held.status <> 'HELD' THEN
        RAISE EXCEPTION 'Reservation is not held'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_reservation_not_held';
    END IF;

    checked_at := clock_timestamp();
    IF checked_at >= owning_order.expires_at THEN
        RAISE EXCEPTION 'Order payment window has closed'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_order_deadline';
    END IF;
    IF checked_at >= held.expires_at THEN
        RAISE EXCEPTION 'Reservation deadline has passed'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_reservation_deadline';
    END IF;
    IF EXISTS (SELECT 1 FROM orders_orderreleaseintent WHERE order_id = NEW.order_id) THEN
        RAISE EXCEPTION 'Order already has a release intent'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_order_release';
    END IF;
    IF EXISTS (
        SELECT 1 FROM inventory_reservationexpiryintent
        WHERE reservation_id = NEW.reservation_id AND status = 'DISPATCHING'
    ) THEN
        RAISE EXCEPTION 'Reservation expiry is already dispatching'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_expiry_dispatching';
    END IF;

    IF EXISTS (
        SELECT 1 FROM payments_paymentattempt
        WHERE reservation_id = NEW.reservation_id AND status <> 'FAILED' AND id <> NEW.id
    ) THEN
        RAISE EXCEPTION 'A prior payment attempt must be failed before another attempt can proceed'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_prior_failed';
    END IF;
    SELECT COALESCE(MAX(attempt_number), 0)::bigint + 1 INTO next_number
        FROM payments_paymentattempt WHERE order_id = NEW.order_id;
    IF NEW.attempt_number > 0 AND NEW.attempt_number <> next_number THEN
        RAISE EXCEPTION 'Payment attempt number must immediately follow its order history'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_number_sequence';
    END IF;
    RETURN NEW;
END;
$$;
"""

# Keep the already-deployed UPDATE, initial state and isolation guards verbatim.
GUARD_PREFIX, _ = PREVIOUS_GUARD.split("    -- Use the existing reservation row")
LIFECYCLE_GUARD = GUARD_PREFIX.replace("BEGIN\n", DECLARE, 1) + INSERT_GUARD


class Migration(migrations.Migration):
    dependencies = [("payments", "0004_payment_dispatch_outbox")]

    operations = [migrations.RunSQL(sql=LIFECYCLE_GUARD, reverse_sql=PREVIOUS_GUARD)]
