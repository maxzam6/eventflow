from django.contrib import admin
from django.urls import include, path

urlpatterns = [
    path("admin/", admin.site.urls),
    path("accounts/", include("accounts.urls")),
    path("api/v1/events/<slug:slug>/waiting-room/", include("waiting_room.urls")),
]
