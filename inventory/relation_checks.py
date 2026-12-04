from datetime import UTC, datetime, timedelta
from uuid import UUID

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def epoch_ms(value):
    return (value - EPOCH) // timedelta(milliseconds=1)


def valid_release_decision(receipt, deadline):
    decision = receipt.get("release_decision_at_ms")
    return type(decision) is int and 0 <= decision < deadline


def original_result_error(result, quantity):
    if not isinstance(result, dict) or result.get("status") not in ("HELD", "INSUFFICIENT_STOCK"):
        return "invalid original result status"
    available = result.get("available")
    if type(available) is not int or available < 0:
        return "invalid original available quantity"
    if result["status"] == "HELD":
        reservation_id = result.get("reservation_id")
        try:
            if str(UUID(reservation_id)) != reservation_id:
                return "invalid original reservation ID"
        except (TypeError, ValueError, AttributeError):
            return "invalid original reservation ID"
        if type(result.get("quantity")) is not int or result["quantity"] != quantity:
            return "original quantity disagrees with the request"
        deadline = result.get("expires_at_ms")
        if type(deadline) is not int or not 0 < deadline <= epoch_ms(datetime.max.replace(tzinfo=UTC)):
            return "invalid original reservation deadline"
    elif {"reservation_id", "quantity", "expires_at_ms"} & result.keys():
        return "insufficient-stock result includes reservation data"
    return None


def request_relation_error(request, reservation):
    """Validate the durable relation against the original outcome, independently of current status."""
    if request.status == "PENDING":
        if reservation is not None:
            return "PENDING request has a Reservation"
        if request.result is not None:
            return "PENDING request already has an original result"
        return None

    error = original_result_error(request.result, request.quantity)
    if error:
        return error
    result = request.result
    if result["status"] != request.status:
        return "request status disagrees with its original result"
    if request.status == "INSUFFICIENT_STOCK":
        if reservation is not None:
            return "INSUFFICIENT_STOCK request has a Reservation"
        return None
    if reservation is None:
        return "HELD request is missing its Reservation"
    if (
        (reservation.user_id, reservation.ticket_type_id, reservation.quantity)
        != (request.user_id, request.ticket_type_id, request.quantity)
    ):
        return "Reservation user, ticket type or quantity disagrees with the request"
    if result["reservation_id"] != str(reservation.pk) or result["expires_at_ms"] != epoch_ms(reservation.expires_at):
        return "original result ID or deadline disagrees with the Reservation"
    return None
