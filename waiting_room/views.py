import json
import logging
from datetime import UTC, datetime
from time import perf_counter

from django.conf import settings
from django.http import Http404
from rest_framework.authentication import SessionAuthentication
from rest_framework.exceptions import NotAuthenticated
from rest_framework.permissions import IsAuthenticated
from rest_framework.renderers import JSONRenderer
from rest_framework.response import Response
from rest_framework.views import APIView

from events.metadata import EventCacheBusy, EventCacheUnavailable, get_event_metadata

from .services import (
    IDEMPOTENCY_KEY,
    SESSION_ID,
    InvalidCredential,
    WaitingRoom,
    WaitingRoomUnavailable,
)

logger = logging.getLogger("waiting_room")


class WaitingRoomView(APIView):
    authentication_classes = (SessionAuthentication,)
    permission_classes = (IsAuthenticated,)
    renderer_classes = (JSONRenderer,)

    def dispatch(self, request, *args, **kwargs):
        self.started = perf_counter()
        self.event_id = None
        return super().dispatch(request, *args, **kwargs)

    def finalize_response(self, request, response, *args, **kwargs):
        response = super().finalize_response(request, response, *args, **kwargs)
        response["Cache-Control"] = "private, no-store"
        logger.info(json.dumps({
            "metric": "waiting_room_api",
            "operation": self.__class__.__name__,
            "event_id": self.event_id,
            "status_code": response.status_code,
            "api_ms": round((perf_counter() - self.started) * 1000, 3),
            "join_requests": int(isinstance(self, JoinView) and request.method == "POST"),
            "rate_limited_requests": int(response.status_code == 429),
        }))
        return response

    def handle_exception(self, exc):
        if isinstance(exc, NotAuthenticated):
            return Response({"code": "LOGIN_REQUIRED"}, status=403)
        if isinstance(exc, EventCacheBusy):
            return self.retry_error("EVENT_CACHE_BUSY", 503)
        if isinstance(exc, EventCacheUnavailable):
            return self.retry_error("EVENT_CACHE_UNAVAILABLE", 503)
        if isinstance(exc, WaitingRoomUnavailable):
            return self.retry_error("WAITING_ROOM_UNAVAILABLE", 503)
        if isinstance(exc, InvalidCredential):
            return Response({"code": "INVALID_CREDENTIAL"}, status=401)
        return super().handle_exception(exc)

    def room(self, request, slug):
        event = get_event_metadata(slug)
        if not event or not event["is_published"] or not event["waiting_room_enabled"]:
            raise Http404
        self.event_id = event["id"]
        return WaitingRoom(self.event_id, request.user.id)

    @staticmethod
    def ticket(request):
        value = request.headers.get("X-Queue-Ticket", "")
        if not SESSION_ID.fullmatch(value):
            raise InvalidCredential
        return value

    @staticmethod
    def admission_token(request):
        kind, _, token = request.headers.get("Authorization", "").partition(" ")
        if kind.lower() != "bearer" or not token:
            raise InvalidCredential
        return token

    @staticmethod
    def retry_error(code, status):
        seconds = settings.WAITING_ROOM_RETRY_AFTER
        return Response({"code": code, "retry_after": seconds}, status=status,
                        headers={"Retry-After": str(seconds)})

    def render_state(self, room, result, *, include_ticket=False):
        state = result["status"]
        if state == "FULL":
            return self.retry_error("QUEUE_FULL", 429)
        if state == "BUSY":
            return self.retry_error("QUEUE_CLEANUP_PENDING", 503)
        payload = {"status": state}
        if include_ticket:
            payload["queue_ticket"] = result["session_id"]
        if state == "WAITING":
            payload.update(position=result["position"], retry_after=settings.WAITING_ROOM_RETRY_AFTER)
        if state in {"WAITING", "ADMITTED"}:
            payload["expires_at"] = datetime.fromtimestamp(result["expires_at"] / 1000, UTC).isoformat()
        if state == "ADMITTED":
            payload["admission_token"] = room.issue_token(result)
        return Response(payload)


class JoinView(WaitingRoomView):
    def post(self, request, slug):
        key = request.headers.get("Idempotency-Key", "")
        if not IDEMPOTENCY_KEY.fullmatch(key):
            return Response({"code": "INVALID_IDEMPOTENCY_KEY"}, status=400)
        room = self.room(request, slug)
        return self.render_state(room, room.join(key), include_ticket=True)


class StatusView(WaitingRoomView):
    def get(self, request, slug):
        ticket = self.ticket(request)
        room = self.room(request, slug)
        return self.render_state(room, room.status(ticket))


class HeartbeatView(WaitingRoomView):
    def post(self, request, slug):
        has_ticket = "X-Queue-Ticket" in request.headers
        if has_ticket and "Authorization" in request.headers:
            return Response({"code": "AMBIGUOUS_CREDENTIAL"}, status=400)
        if has_ticket:
            ticket = self.ticket(request)
            room = self.room(request, slug)
            return self.render_state(room, room.waiting_heartbeat(ticket))
        token = self.admission_token(request)
        room = self.room(request, slug)
        return self.render_state(room, room.heartbeat(token))


class LeaveView(WaitingRoomView):
    def post(self, request, slug):
        if "X-Queue-Ticket" in request.headers:
            ticket, token = self.ticket(request), None
        else:
            ticket, token = None, self.admission_token(request)
        room = self.room(request, slug)
        return self.render_state(room, room.leave(ticket=ticket, token=token))
