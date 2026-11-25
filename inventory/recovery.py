from .models import Reservation, TicketType


def prepare_rebuild(ticket_type_id, *, using="default"):
    """Read the durable inputs for an offline rebuild while inventory writers are paused."""
    ticket_type = TicketType.objects.using(using).only("capacity").get(pk=ticket_type_id)
    reservations = Reservation.objects.using(using).filter(ticket_type_id=ticket_type_id)
    return {
        "ticket_type_id": ticket_type.pk,
        "capacity": ticket_type.capacity,
        "reservations": list(reservations.order_by("created_at", "pk").values(
            "id", "user_id", "request_id", "quantity", "status", "expires_at", "created_at",
        )),
    }
