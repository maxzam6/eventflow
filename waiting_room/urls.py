from django.urls import path

from .views import HeartbeatView, JoinView, LeaveView, StatusView

urlpatterns = [
    path("join/", JoinView.as_view(), name="waiting-room-join"),
    path("status/", StatusView.as_view(), name="waiting-room-status"),
    path("heartbeat/", HeartbeatView.as_view(), name="waiting-room-heartbeat"),
    path("leave/", LeaveView.as_view(), name="waiting-room-leave"),
]
