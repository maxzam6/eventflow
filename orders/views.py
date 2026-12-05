import logging
from uuid import UUID

from django.db import DatabaseError
from rest_framework.authentication import SessionAuthentication
from rest_framework.exceptions import NotAuthenticated, ParseError, UnsupportedMediaType
from rest_framework.pagination import LimitOffsetPagination
from rest_framework.parsers import JSONParser
from rest_framework.permissions import IsAuthenticated
from rest_framework.renderers import JSONRenderer
from rest_framework.response import Response
from rest_framework.views import APIView

from inventory.coordination import InventoryPaused
from inventory.services import InventoryUnavailable

from .models import Order, OrderStatus
from .release_intents import ReleaseExpiryIncomplete
from .services import OrderCancellationDenied, OrderCancellationStatus, OrderError, cancel_order, create_order

logger = logging.getLogger(__name__)


class OrdersView(APIView):
    authentication_classes = (SessionAuthentication,)
    permission_classes = (IsAuthenticated,)
    renderer_classes = (JSONRenderer,)
    parser_classes = (JSONParser,)

    def finalize_response(self, request, response, *args, **kwargs):
        response = super().finalize_response(request, response, *args, **kwargs)
        response["Cache-Control"] = "private, no-store"
        return response

    def handle_exception(self, exc):
        if isinstance(exc, NotAuthenticated):
            return Response({"code": "LOGIN_REQUIRED"}, status=403)
        if isinstance(exc, ParseError):
            return Response({"code": "INVALID_REQUEST"}, status=400)
        if isinstance(exc, DatabaseError):
            return Response({"code": "DATABASE_UNAVAILABLE"}, status=503)
        return super().handle_exception(exc)

    def owned_orders(self, request):
        return Order.objects.filter(purchase_request__user_id=request.user.pk).select_related("purchase_request")


class CreateOrderView(OrdersView):
    def post(self, request, request_id):
        if request.data != {}:
            return Response({"code": "INVALID_REQUEST"}, status=400)

        raw_key = request.headers.get("Idempotency-Key")
        key = None
        if raw_key is not None:
            try:
                key = UUID(raw_key)
            except ValueError:
                return Response({"code": "INVALID_REQUEST"}, status=400)
            if str(key) != raw_key:
                return Response({"code": "INVALID_REQUEST"}, status=400)

        try:
            order, created = create_order(request_id, user_id=request.user.pk, idempotency_key=key)
        except OrderError as error:
            return Response({"code": error.code}, status=error.http_status)
        except InventoryPaused:
            return Response({"code": "INVENTORY_PAUSED"}, status=503)
        except InventoryUnavailable:
            return Response({"code": "INVENTORY_UNAVAILABLE"}, status=503)
        return Response(_order_data(order), status=201 if created else 200)


class CancelOrderView(OrdersView):
    def post(self, request, order_id):
        if request.stream is None or request.data != {}:
            return Response({"code": "INVALID_REQUEST"}, status=400)

        result = cancel_order(order_id, user_id=request.user.pk)
        operation_id = str(result.operation_id) if result.operation_id is not None else None
        if result.status == OrderCancellationStatus.CANCELLED:
            order = self.owned_orders(request).filter(pk=order_id, reservation__user_id=request.user.pk).first()
            if order is None:
                return Response({"code": "ORDER_NOT_FOUND"}, status=404)
            if order.status != OrderStatus.CANCELLED:
                return Response({"code": "ORDER_CANCELLATION_CONFLICT"}, status=409)
            return Response({"code": "CANCELLED", "order": _order_data(order), "operation_id": operation_id})

        identifiers = {"order_id": str(result.order_id), "operation_id": operation_id}
        if result.status == OrderCancellationStatus.EXPIRED:
            return Response({"code": "ORDER_EXPIRED", **identifiers}, status=409)
        if result.status == OrderCancellationStatus.PENDING:
            return Response({"code": "ORDER_TRANSITION_PENDING", **identifiers}, status=202)
        raise RuntimeError("Unexpected order cancellation result")

    def handle_exception(self, exc):
        if isinstance(exc, OrderCancellationDenied):
            return Response({"code": exc.reason}, status=exc.http_status)
        if isinstance(exc, OrderError):
            return Response({"code": exc.code}, status=exc.http_status)
        if isinstance(exc, InventoryPaused):
            return Response({"code": "INVENTORY_PAUSED"}, status=503)
        if isinstance(exc, InventoryUnavailable):
            return Response({"code": "INVENTORY_UNAVAILABLE"}, status=503)
        if isinstance(exc, ReleaseExpiryIncomplete):
            if exc.status in ("NOT_DUE", OrderStatus.PENDING_PAYMENT):
                return Response({
                    "code": "ORDER_TRANSITION_PENDING",
                    "order_id": str(self.kwargs["order_id"]),
                    "operation_id": str(exc.operation_id) if exc.operation_id is not None else None,
                }, status=202)
            return Response({"code": "INVENTORY_RECOVERY_REQUIRED"}, status=503)
        if isinstance(exc, UnsupportedMediaType):
            return Response({"code": "INVALID_REQUEST"}, status=400)
        try:
            return super().handle_exception(exc)
        except Exception:
            # Keep unexpected failures visible in logs and apply the same cache policy to their 500 response.
            logger.exception("Unexpected order cancellation failure")
            return Response({"code": "INTERNAL_ERROR"}, status=500)


class OrderPagination(LimitOffsetPagination):
    default_limit = 20
    max_limit = 100


class OrderListView(OrdersView):
    def get(self, request):
        orders = self.owned_orders(request).order_by("-created_at", "-pk")
        paginator = OrderPagination()
        page = paginator.paginate_queryset(orders, request, view=self)
        return paginator.get_paginated_response([_order_data(order) for order in page])


class OrderDetailsView(OrdersView):
    def get(self, request, order_id):
        order = self.owned_orders(request).filter(pk=order_id).first()
        if order is None:
            return Response({"code": "ORDER_NOT_FOUND"}, status=404)
        return Response(_order_data(order))


def _order_data(order):
    purchase = order.purchase_request
    return {
        "order_id": str(order.pk), "purchase_request_id": str(order.purchase_request_id),
        "reservation_id": str(order.reservation_id), "status": order.status,
        "amount": format(order.amount, f".{purchase.currency_places}f"), "currency": order.currency,
        "created_at": order.created_at.isoformat(), "expires_at": order.expires_at.isoformat(),
        "paid_at": order.paid_at.isoformat() if order.paid_at is not None else None,
        "updated_at": order.updated_at.isoformat(),
        "purchase_request": {
            "request_id": str(purchase.pk), "revision_number": purchase.revision_number,
            "event_id": purchase.event_id, "ticket_type_id": purchase.ticket_type_id,
            "product_name": purchase.product_name, "quantity": purchase.quantity,
            "quote_expires_at": purchase.quote_expires_at.isoformat(),
        },
    }
