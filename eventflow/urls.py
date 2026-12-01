from django.contrib import admin
from django.urls import include, path

from inventory.views import PurchaseRequestView
from purchases.views import InitialPurchaseView, PurchaseRevisionView

urlpatterns = [
    path("admin/", admin.site.urls),
    path("api/v1/", include("orders.urls")),
    path("api/v1/reservations/<uuid:reservation_id>/purchase-requests/", InitialPurchaseView.as_view(),
         name="initial-purchase"),
    path("api/v1/purchase-requests/<uuid:request_id>/revisions/", PurchaseRevisionView.as_view(),
         name="purchase-revision"),
    path("accounts/", include("accounts.urls")),
    path("api/v1/events/<slug:slug>/waiting-room/", include("waiting_room.urls")),
    path("api/v1/events/<slug:slug>/purchase-requests/", PurchaseRequestView.as_view(), name="purchase-request"),
]
