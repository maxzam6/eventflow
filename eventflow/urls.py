from django.contrib import admin
from django.urls import include, path

from inventory.views import PurchaseRequestView

urlpatterns = [
    path("admin/", admin.site.urls),
    path("accounts/", include("accounts.urls")),
    path("api/v1/events/<slug:slug>/waiting-room/", include("waiting_room.urls")),
    path("api/v1/events/<slug:slug>/purchase-requests/", PurchaseRequestView.as_view(), name="purchase-request"),
]
