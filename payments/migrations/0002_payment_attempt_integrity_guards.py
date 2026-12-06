from django.db import migrations, models


HARDEN_PAYMENT_GUARDS = """
CREATE OR REPLACE FUNCTION payments_guard_attempt_write() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF (NEW.id, NEW.order_id, NEW.reservation_id, NEW.attempt_number, NEW.provider, NEW.amount, NEW.currency)
           IS DISTINCT FROM
           (OLD.id, OLD.order_id, OLD.reservation_id, OLD.attempt_number, OLD.provider, OLD.amount, OLD.currency) THEN
            RAISE EXCEPTION 'Payment attempt identity and locked terms are immutable'
                USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_immutable';
        END IF;
        IF OLD.provider_payment_id IS NOT NULL
           AND NEW.provider_payment_id IS DISTINCT FROM OLD.provider_payment_id THEN
            RAISE EXCEPTION 'Provider payment ID cannot change after assignment'
                USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_provider_id_immutable';
        END IF;

        IF NEW.status IS DISTINCT FROM OLD.status AND (
            CASE OLD.status
                WHEN 'DISPATCHING' THEN NEW.status IN ('PENDING', 'UNKNOWN', 'SUCCEEDED', 'FAILED')
                WHEN 'PENDING' THEN NEW.status IN ('UNKNOWN', 'SUCCEEDED', 'FAILED')
                WHEN 'UNKNOWN' THEN NEW.status IN ('PENDING', 'SUCCEEDED', 'FAILED')
                ELSE FALSE
            END
        ) IS NOT TRUE THEN
            RAISE EXCEPTION 'Payment attempt cannot transition from % to %', OLD.status, NEW.status
                USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_status_transition';
        END IF;

        -- Updates never reclaim a slot: a failed attempt cannot leave its terminal state.
        RETURN NEW;
    END IF;

    -- Eligibility must use a fresh snapshot after waiting for the reservation lock.
    IF current_setting('transaction_isolation') NOT IN ('read committed', 'read uncommitted') THEN
        RAISE EXCEPTION 'Claiming a payment attempt requires a fresh transaction snapshot after locking'
            USING ERRCODE = '0A000',
                  HINT = 'Use the project default READ COMMITTED isolation for payment attempt creation.';
    END IF;

    -- Use the existing reservation row to serialize eligibility checks across orders.
    PERFORM 1 FROM inventory_reservation WHERE id = NEW.reservation_id FOR NO KEY UPDATE;
    IF EXISTS (
        SELECT 1
        FROM payments_paymentattempt
        WHERE reservation_id = NEW.reservation_id
          AND status <> 'FAILED'
          AND id <> NEW.id
    ) THEN
        RAISE EXCEPTION 'A prior payment attempt must be failed before another attempt can proceed'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_prior_failed';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION payments_reject_attempt_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Payment attempts are audit records and cannot be deleted'
        USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_delete_forbidden';
END;
$$;

CREATE TRIGGER payment_attempt_delete_guard
BEFORE DELETE ON payments_paymentattempt
FOR EACH ROW EXECUTE FUNCTION payments_reject_attempt_delete();
"""

RESTORE_PAYMENT_GUARDS = """
DROP TRIGGER payment_attempt_delete_guard ON payments_paymentattempt;
DROP FUNCTION payments_reject_attempt_delete();

CREATE OR REPLACE FUNCTION payments_guard_attempt_write() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF (NEW.id, NEW.order_id, NEW.reservation_id, NEW.attempt_number, NEW.provider, NEW.amount, NEW.currency)
           IS DISTINCT FROM
           (OLD.id, OLD.order_id, OLD.reservation_id, OLD.attempt_number, OLD.provider, OLD.amount, OLD.currency) THEN
            RAISE EXCEPTION 'Payment attempt identity and locked terms are immutable'
                USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_immutable';
        END IF;
        -- Only moving a failed attempt into the occupied states claims a slot.
        IF OLD.status <> 'FAILED' OR NEW.status = 'FAILED' THEN
            RETURN NEW;
        END IF;
    END IF;

    -- Eligibility must use a fresh snapshot after waiting for the reservation lock.
    IF current_setting('transaction_isolation') NOT IN ('read committed', 'read uncommitted') THEN
        RAISE EXCEPTION 'Claiming a payment attempt requires a fresh transaction snapshot after locking'
            USING ERRCODE = '0A000',
                  HINT = 'Use the project default READ COMMITTED isolation for payment attempt creation.';
    END IF;

    -- Use the existing reservation row to serialize eligibility checks across orders.
    PERFORM 1 FROM inventory_reservation WHERE id = NEW.reservation_id FOR NO KEY UPDATE;
    IF EXISTS (
        SELECT 1
        FROM payments_paymentattempt
        WHERE reservation_id = NEW.reservation_id
          AND status <> 'FAILED'
          AND id <> NEW.id
    ) THEN
        RAISE EXCEPTION 'A prior payment attempt must be failed before another attempt can proceed'
            USING ERRCODE = '23514', CONSTRAINT = 'payment_attempt_prior_failed';
    END IF;
    RETURN NEW;
END;
$$;
"""


class Migration(migrations.Migration):
    dependencies = [("payments", "0001_initial")]

    operations = [
        migrations.AddConstraint(
            model_name="paymentattempt",
            constraint=models.CheckConstraint(
                condition=models.Q(provider_payment_id__isnull=True) | ~models.Q(provider_payment_id=""),
                name="payment_attempt_provider_id_nonempty",
            ),
        ),
        migrations.RunSQL(HARDEN_PAYMENT_GUARDS, RESTORE_PAYMENT_GUARDS),
    ]
