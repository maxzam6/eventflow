from django.db import migrations


LOCK_TABLES = """
LOCK TABLE inventory_reservation, inventory_tickettype, purchases_purchaserequest
IN ACCESS EXCLUSIVE MODE;
"""

CHECK_HISTORY = """
DO $$
DECLARE
    mismatched_revisions text;
    invalid_current_chains text;
BEGIN
    SELECT string_agg(
        format('%s (Reservation %s)', purchase.request_id, purchase.reservation_id),
        ', ' ORDER BY purchase.request_id
    )
    INTO mismatched_revisions
    FROM purchases_purchaserequest AS purchase
    LEFT JOIN inventory_reservation AS reservation ON reservation.id = purchase.reservation_id
    LEFT JOIN inventory_tickettype AS ticket ON ticket.id = reservation.ticket_type_id
    WHERE (purchase.user_id, purchase.ticket_type_id, purchase.quantity, purchase.event_id)
        IS DISTINCT FROM (reservation.user_id, reservation.ticket_type_id, reservation.quantity, ticket.event_id);

    SELECT string_agg(reservation_id::text, ', ' ORDER BY reservation_id)
    INTO invalid_current_chains
    FROM (
        SELECT reservation_id
        FROM purchases_purchaserequest
        GROUP BY reservation_id
        HAVING count(*) FILTER (WHERE status = 'CURRENT') <> 1
    ) AS invalid_chains;

    IF mismatched_revisions IS NOT NULL OR invalid_current_chains IS NOT NULL THEN
        RAISE EXCEPTION 'Purchase integrity preflight failed'
            USING ERRCODE = '23514',
            DETAIL = concat_ws(chr(10),
                'Mismatched PurchaseRequest IDs: ' || mismatched_revisions,
                'Reservation IDs without exactly one CURRENT: ' || invalid_current_chains
            );
    END IF;
END;
$$;
"""

ADD_REFERENCE_KEYS = """
ALTER TABLE inventory_reservation
    ADD CONSTRAINT reservation_purchase_identity_key UNIQUE (id, user_id, ticket_type_id, quantity);
ALTER TABLE inventory_tickettype
    ADD CONSTRAINT ticket_purchase_event_key UNIQUE (id, event_id);
ALTER TABLE purchases_purchaserequest
    ADD CONSTRAINT purchase_reservation_identity_fk
        FOREIGN KEY (reservation_id, user_id, ticket_type_id, quantity)
        REFERENCES inventory_reservation (id, user_id, ticket_type_id, quantity) ON UPDATE RESTRICT,
    ADD CONSTRAINT purchase_ticket_event_fk
        FOREIGN KEY (ticket_type_id, event_id)
        REFERENCES inventory_tickettype (id, event_id) ON UPDATE RESTRICT;
"""

DROP_REFERENCE_KEYS = """
ALTER TABLE purchases_purchaserequest
    DROP CONSTRAINT purchase_reservation_identity_fk,
    DROP CONSTRAINT purchase_ticket_event_fk;
ALTER TABLE inventory_tickettype DROP CONSTRAINT ticket_purchase_event_key;
ALTER TABLE inventory_reservation DROP CONSTRAINT reservation_purchase_identity_key;
"""

ADD_CURRENT_GUARD = """
CREATE FUNCTION purchases_require_current() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM purchases_purchaserequest
        WHERE reservation_id = OLD.reservation_id AND status = 'CURRENT'
    ) THEN
        RAISE EXCEPTION 'Reservation % must retain a CURRENT PurchaseRequest', OLD.reservation_id
            USING ERRCODE = '23514', CONSTRAINT = 'purchase_current_required';
    END IF;
    RETURN NULL;
END;
$$;

-- The existing guard requires CURRENT on insert and blocks deletes and reactivation.
-- Retiring the current version is the only transition that can leave a chain without one.
CREATE CONSTRAINT TRIGGER purchase_current_required
AFTER UPDATE OF status ON purchases_purchaserequest
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW
WHEN (OLD.status = 'CURRENT' AND NEW.status = 'SUPERSEDED')
EXECUTE FUNCTION purchases_require_current();
"""

DROP_CURRENT_GUARD = """
DROP TRIGGER purchase_current_required ON purchases_purchaserequest;
DROP FUNCTION purchases_require_current();
"""


class Migration(migrations.Migration):
    dependencies = [("purchases", "0001_initial")]
    operations = [
        migrations.RunSQL(LOCK_TABLES + CHECK_HISTORY, reverse_sql=migrations.RunSQL.noop),
        migrations.RunSQL(ADD_REFERENCE_KEYS, reverse_sql=DROP_REFERENCE_KEYS),
        migrations.RunSQL(ADD_CURRENT_GUARD, reverse_sql=DROP_CURRENT_GUARD),
    ]
