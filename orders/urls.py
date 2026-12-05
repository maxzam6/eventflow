from django.urls import path

from .views import CancelOrderView, CreateOrderView, OrderDetailsView, OrderListView


urlpatterns = [
    path("purchase-requests/<uuid:request_id>/orders/", CreateOrderView.as_view(), name="order-create"),
    path("orders/", OrderListView.as_view(), name="order-list"),
    path("orders/<uuid:order_id>/", OrderDetailsView.as_view(), name="order-detail"),
    path("orders/<uuid:order_id>/cancel/", CancelOrderView.as_view(), name="order-cancel"),
]
