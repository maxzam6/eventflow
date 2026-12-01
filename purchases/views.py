from uuid import UUID

from django.db import DatabaseError
from django.utils import timezone
from rest_framework.authentication import SessionAuthentication
from rest_framework.exceptions import NotAuthenticated, ParseError
from rest_framework.parsers import JSONParser
from rest_framework.permissions import IsAuthenticated
from rest_framework.renderers import JSONRenderer
from rest_framework.response import Response
from rest_framework.views import APIView

from inventory.coordination import InventoryPaused
from inventory.services import InventoryUnavailable

from .quotes import QuoteUnavailable
from .services import PurchaseError, create_initial_purchase, revise_purchase


class PurchaseView(APIView):
    authentication_classes = (SessionAuthentication,)
    permission_classes = (IsAuthenticated,)
    renderer_classes = (JSONRenderer,)
    parser_classes = (JSONParser,)
    currency_required = False

    def finalize_response(self, request, response, *args, **kwargs):
        response = super().finalize_response(request, response, *args, **kwargs)
        response["Cache-Control"] = "private, no-store"
        return response

    def handle_exception(self, exc):
        if isinstance(exc, NotAuthenticated):
            return Response({"code": "LOGIN_REQUIRED"}, status=403)
        if isinstance(exc, ParseError):
            return Response({"code": "INVALID_REQUEST"}, status=400)
        return super().handle_exception(exc)

    def post(self, request, **route):
        raw_key = request.headers.get("Idempotency-Key", "")
        try:
            key = UUID(raw_key)
        except ValueError:
            return Response({"code": "INVALID_REQUEST"}, status=400)
        data = request.data
        if str(key) != raw_key or not isinstance(data, dict):
            return Response({"code": "INVALID_REQUEST"}, status=400)
        if {"quantity", "ticket_type", "ticket_type_id"} & data.keys():
            return Response({"code": "INVENTORY_CHANGE_REQUIRED"}, status=409)
        if data.keys() - {"target_currency"} or (self.currency_required and "target_currency" not in data):
            return Response({"code": "INVALID_REQUEST"}, status=400)
        if "target_currency" in data and not isinstance(data["target_currency"], str):
            return Response({"code": "INVALID_REQUEST"}, status=400)

        try:
            version, created = self.submit(
                user_id=request.user.pk, idempotency_key=key, target_currency=data.get("target_currency"), **route,
            )
        except PurchaseError as error:
            return Response({"code": error.code}, status=error.http_status)
        except QuoteUnavailable:
            return Response({"code": "QUOTE_UNAVAILABLE"}, status=503)
        except InventoryPaused:
            return Response({"code": "INVENTORY_PAUSED"}, status=503)
        except (DatabaseError, InventoryUnavailable):
            return Response({"code": "INVENTORY_UNAVAILABLE"}, status=503)
        return Response(_version_data(version), status=201 if created else 200)


class InitialPurchaseView(PurchaseView):
    currency_required = True
    submit = staticmethod(create_initial_purchase)


class PurchaseRevisionView(PurchaseView):
    submit = staticmethod(revise_purchase)


def _version_data(version):
    return {
        "request_id": str(version.pk), "reservation_id": str(version.reservation_id),
        "previous_request_id": str(version.previous_request_id) if version.previous_request_id else None,
        "source_request_id": str(version.source_request_id) if version.source_request_id else None,
        "revision_number": version.revision_number, "status": version.status,
        "event_id": version.event_id, "ticket_type_id": version.ticket_type_id,
        "product_name": version.product_name, "quantity": version.quantity,
        "original_unit_price": format(version.original_unit_price, ".2f"), "original_currency": version.original_currency,
        "target_currency": version.target_currency, "exchange_rate": format(version.exchange_rate, ".12f"),
        "rate_source": version.rate_source, "rate_at": version.rate_at.isoformat(),
        "quoted_at": version.quoted_at.isoformat(), "quote_expires_at": version.quote_expires_at.isoformat(),
        "quote_expired": version.quote_expires_at <= timezone.now(),
        "rounding_mode": version.rounding_mode, "currency_places": version.currency_places,
        "final_amount": format(version.final_amount, f".{version.currency_places}f"),
        "created_at": version.created_at.isoformat(),
    }
