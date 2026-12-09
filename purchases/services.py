from datetime import timedelta

from django.conf import settings
from django.utils import timezone

from inventory.coordination import inventory_transaction
from inventory.m2 import require_mutable_hold
from inventory.models import Reservation
from inventory.relation_checks import EPOCH, epoch_ms, request_relation_error
from inventory.services import Inventory

from . import quotes
from .models import PurchaseRequest

PRODUCT_FIELDS = ("event_id", "ticket_type_id", "product_name", "quantity", "original_unit_price", "original_currency")


class PurchaseError(Exception):
    def __init__(self, code, http_status):
        super().__init__(code)
        self.code = code
        self.http_status = http_status


def create_initial_purchase(reservation_id, *, user_id, idempotency_key, target_currency):
    return _create_revision(reservation_id, None, user_id, idempotency_key, target_currency)


def revise_purchase(request_id, *, user_id, idempotency_key, target_currency=None):
    source = PurchaseRequest.objects.filter(
        pk=request_id, user_id=user_id, reservation__user_id=user_id,
    ).first()
    if source is None:
        raise PurchaseError("PURCHASE_REQUEST_NOT_FOUND", 404)
    target_currency = source.target_currency if target_currency is None else target_currency
    return _create_revision(source.reservation_id, source, user_id, idempotency_key, target_currency)


def _create_revision(reservation_id, source, user_id, idempotency_key, target_currency):
    if not isinstance(target_currency, str) or target_currency not in quotes.CURRENCY_PLACES:
        raise PurchaseError("UNSUPPORTED_CURRENCY", 400)
    owned = Reservation.objects.filter(pk=reservation_id, user_id=user_id)
    reservation = owned.first()
    if reservation is None:
        raise PurchaseError("RESERVATION_NOT_FOUND", 404)
    versions = PurchaseRequest.objects.filter(reservation_id=reservation.pk)
    source_id = source.pk if source else None
    replay = _get_replay(versions, idempotency_key, source_id, target_currency)
    if replay is not None:
        return replay, False
    _require_held(reservation)
    if source is None and versions.exists():
        raise PurchaseError("PURCHASE_REQUEST_EXISTS", 409)
    original_currency = source.original_currency if source else settings.TICKET_PRICE_CURRENCY
    if original_currency not in quotes.CURRENCY_PLACES:
        raise quotes.QuoteUnavailable

    # Provider I/O is outside the reservation transaction. Recheck under the row lock.
    try:
        rate = quotes.get_rate(original_currency, target_currency)
    except quotes.QuoteUnavailable:
        # A concurrent replay can have committed even if this caller's quote failed.
        replay = _get_replay(versions, idempotency_key, source_id, target_currency)
        if replay is not None:
            return replay, False
        raise

    with inventory_transaction(durable=True):
        reservation = owned.select_for_update().first()
        if reservation is None:
            raise PurchaseError("RESERVATION_NOT_FOUND", 404)
        replay = _get_replay(versions, idempotency_key, source_id, target_currency)
        if replay is not None:
            return replay, False
        _require_held(reservation)
        current = versions.filter(status=PurchaseRequest.Status.CURRENT).first()
        if source is None and current is not None:
            raise PurchaseError("PURCHASE_REQUEST_EXISTS", 409)
        if source is not None and current is None:
            raise PurchaseError("PURCHASE_VERSION_CONFLICT", 409)

        require_mutable_hold(reservation)
        now = _verify_live_hold(reservation)
        product = _product_snapshot(reservation, source, original_currency)
        quote = quotes.quote_values(
            unit_price=product["original_unit_price"], quantity=reservation.quantity, original_currency=original_currency,
            target_currency=target_currency, rate=rate, now=now, reservation_deadline=reservation.expires_at,
        )

        try:
            quotes.validate_locked_amount(quote["final_amount"])
        except ValueError:
            raise quotes.QuoteUnavailable from None

        if current is not None:
            versions.filter(pk=current.pk).update(status=PurchaseRequest.Status.SUPERSEDED)
        version = versions.create(
            reservation_id=reservation.pk, user_id=user_id, source_request=source, previous_request=current,
            revision_number=current.revision_number + 1 if current else 1,
            idempotency_key=idempotency_key, target_currency=target_currency, **product, **quote,
        )
        return version, True


def _require_held(reservation):
    if reservation.status != Reservation.Status.HELD:
        raise PurchaseError("RESERVATION_INACTIVE", 409)
    if reservation.expires_at <= timezone.now():
        raise PurchaseError("RESERVATION_EXPIRED", 409)


def _verify_live_hold(reservation):
    if request_relation_error(reservation.request, reservation):
        raise PurchaseError("INVENTORY_STATE_CONFLICT", 503)

    live = Inventory(reservation.ticket_type_id).inspect_hold(reservation.pk)
    deadline = epoch_ms(reservation.expires_at)
    if (
        live["status"] != "HELD" or live.get("reservation_id") != str(reservation.pk)
        or type(live.get("quantity")) is not int or live["quantity"] != reservation.quantity
        or live.get("expires_at_ms") != deadline or live.get("expiry_score") != deadline
        or type(live.get("now_ms")) is not int
    ):
        raise PurchaseError("INVENTORY_STATE_CONFLICT", 503)
    if live["now_ms"] >= deadline:
        raise PurchaseError("RESERVATION_EXPIRED", 409)
    return max(timezone.now(), EPOCH + timedelta(milliseconds=live["now_ms"]))


def _product_snapshot(reservation, source, original_currency):
    ticket = reservation.ticket_type
    if source is None:
        return {
            "event_id": ticket.event_id, "ticket_type_id": ticket.pk, "product_name": ticket.name,
            "quantity": reservation.quantity, "original_unit_price": ticket.price, "original_currency": original_currency,
        }
    if (source.event_id, source.ticket_type_id, source.quantity) != (
        ticket.event_id, ticket.pk, reservation.quantity,
    ):
        raise PurchaseError("INVENTORY_STATE_CONFLICT", 503)
    return {field: getattr(source, field) for field in PRODUCT_FIELDS}


def _get_replay(versions, key, source_id, target_currency):
    existing = versions.filter(idempotency_key=key).first()
    if existing is not None and (existing.source_request_id, existing.target_currency) != (source_id, target_currency):
        raise PurchaseError("IDEMPOTENCY_CONFLICT", 409)
    return existing
