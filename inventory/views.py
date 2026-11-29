from datetime import timedelta
from uuid import UUID

from django.db import DatabaseError
from rest_framework.authentication import SessionAuthentication
from rest_framework.exceptions import NotAuthenticated, ParseError
from rest_framework.parsers import JSONParser
from rest_framework.permissions import IsAuthenticated
from rest_framework.renderers import JSONRenderer
from rest_framework.response import Response
from rest_framework.views import APIView

from waiting_room.services import InvalidCredential, WaitingRoomUnavailable

from .coordination import InventoryPaused
from .relation_checks import EPOCH
from .reservation_service import submit_purchase_request
from .services import InventoryUnavailable


class PurchaseRequestView(APIView):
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
        return super().handle_exception(exc)

    def post(self, request, slug):
        key = request.headers.get("Idempotency-Key", "")
        try:
            request_id = UUID(key)
        except ValueError:
            return Response({"code": "INVALID_REQUEST"}, status=400)
        if str(request_id) != key:
            return Response({"code": "INVALID_REQUEST"}, status=400)

        data = request.data
        if not isinstance(data, dict) or data.keys() != {"ticket_type_id", "quantity"}:
            return Response({"code": "INVALID_REQUEST"}, status=400)

        scheme, _, token = request.headers.get("Authorization", "").partition(" ")
        try:
            result = submit_purchase_request(
                request_id, event_slug=slug, user_id=request.user.pk,
                ticket_type_id=data["ticket_type_id"], quantity=data["quantity"],
                token=token if scheme.lower() == "bearer" else "",
            )
        except InvalidCredential:
            return Response({"code": "INVALID_CREDENTIAL"}, status=401, headers={"WWW-Authenticate": "Bearer"})
        except WaitingRoomUnavailable:
            return Response({"code": "WAITING_ROOM_UNAVAILABLE"}, status=503)
        except InventoryPaused:
            return Response({"code": "INVENTORY_PAUSED"}, status=503)
        except (InventoryUnavailable, DatabaseError):
            return Response({"code": "INVENTORY_UNAVAILABLE"}, status=503)

        code = result["status"]
        if code == "HELD":
            expires_at = EPOCH + timedelta(milliseconds=result["expires_at_ms"])
            return Response({
                "request_id": str(request_id), "reservation_id": result["reservation_id"],
                "status": code, "expires_at": expires_at.isoformat(), "available": result["available"],
            }, status=201)
        if code == "INSUFFICIENT_STOCK":
            return Response({
                "code": code, "status": code, "request_id": str(request_id), "available": result["available"],
            }, status=409)
        if code in ("IDEMPOTENCY_CONFLICT", "ADMISSION_ALREADY_USED"):
            return Response({"code": code}, status=409)
        if code == "TICKET_UNAVAILABLE":
            return Response({"code": code}, status=404)
        return Response({"code": code}, status=400)
