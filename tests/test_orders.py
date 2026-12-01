import io
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
from threading import Barrier
from uuid import uuid4

import pytest
from django.contrib.auth import get_user_model
from django.db import IntegrityError, connections, transaction
from django.middleware.csrf import get_token
from django.test import Client, RequestFactory
from django.utils import timezone

from inventory.models import InventoryRequest, Reservation, TicketType
from inventory.reservation_service import release_reservation
from inventory.services import Inventory
from orders.models import BLOCKING_ORDER, Order, OrderStatus
from orders.services import OrderError, create_order
from purchases import quotes
from purchases.models import PurchaseRequest
from purchases.services import create_initial_purchase, revise_purchase
from test_inventory import disable_broker_publish, inventory_redis_snapshot, journal_reserve, open_ticket, redis_db


pytestmark = pytest.mark.django_db(transaction=True)


def open_checkout(name):
    ticket, buyer = open_ticket(name)
    hold = journal_reserve(ticket, buyer, uuid4(), 2, ttl_ms=900_000)
    purchase, _ = create_initial_purchase(
        hold["reservation_id"], user_id=buyer.pk, idempotency_key=uuid4(), target_currency="USD",
    )
    return ticket, buyer, purchase


@pytest.fixture
def checkout(redis_db, settings, client):
    settings.TICKET_PRICE_CURRENCY = "USD"
    settings.OPEN_EXCHANGE_RATES_APP_ID = ""
    settings.ORDER_PAYMENT_TTL = 600
    ticket, buyer, purchase = open_checkout("order")
    client.force_login(buyer)
    return ticket, buyer, purchase


def post_order(client, purchase_id, *, key=None, data=None, headers=None):
    headers = dict(headers or {})
    if key is not None:
        headers["Idempotency-Key"] = str(key)
    return client.post(
        f"/api/v1/purchase-requests/{purchase_id}/orders/",
        {} if data is None else data, content_type="application/json", headers=headers,
    )


def test_order_creation_uses_saved_quote_and_leaves_inventory_intact(checkout, client, redis_db, monkeypatch):
    ticket, _, purchase = checkout
    before_hold = Reservation.objects.values().get(pk=purchase.reservation_id)
    before_inventory = inventory_redis_snapshot(redis_db)
    before_requests = InventoryRequest.objects.count()

    def unexpected_quote(*args, **kwargs):
        pytest.fail("Order creation must use persisted terms")

    monkeypatch.setattr(quotes, "get_rate", unexpected_quote)
    TicketType.objects.filter(pk=ticket.pk).update(price=Decimal("125.00"))
    response = post_order(client, purchase.pk)
    assert response.status_code == 201
    assert response["Cache-Control"] == "private, no-store"
    data = response.json()
    order = Order.objects.get(pk=data["order_id"])
    assert data["amount"] == "30.00" and data["currency"] == "USD"
    assert order.amount == purchase.final_amount and order.currency == purchase.target_currency
    assert order.status == OrderStatus.PENDING_PAYMENT
    assert order.purchase_request_id == purchase.pk and order.reservation_id == purchase.reservation_id
    assert order.expires_at == order.created_at + timedelta(seconds=600)
    assert order.expires_at > purchase.quote_expires_at
    assert order.paid_at is None
    assert Reservation.objects.values().get(pk=purchase.reservation_id) == before_hold
    assert InventoryRequest.objects.count() == before_requests
    assert inventory_redis_snapshot(redis_db) == before_inventory


def test_new_quote_and_replacement_leave_original_order_terms_intact(checkout, client, redis_db, settings, monkeypatch):
    ticket, buyer, first = checkout
    original = post_order(client, first.pk).json()
    settings.OPEN_EXCHANGE_RATES_APP_ID = "test-token"
    feed = {"timestamp": int(timezone.now().timestamp()), "base": "USD", "rates": {"EUR": 0.75}}
    monkeypatch.setattr(quotes, "urlopen", lambda *args, **kwargs: io.BytesIO(json.dumps(feed).encode()))
    inventory_before = inventory_redis_snapshot(redis_db)

    TicketType.objects.filter(pk=ticket.pk).update(price=Decimal("125.00"))
    second, _ = revise_purchase(first.pk, user_id=buyer.pk, idempotency_key=uuid4(), target_currency="EUR")
    before = client.get(f"/api/v1/orders/{original['order_id']}/").json()
    assert before["amount"] == "30.00" and before["currency"] == "USD"
    assert before["status"] == "PENDING_PAYMENT"

    fresh = post_order(client, second.pk)
    assert fresh.status_code == 201
    data = fresh.json()
    assert data["order_id"] != original["order_id"]
    assert data["amount"] == "22.50" and data["currency"] == "EUR"
    assert data["reservation_id"] == original["reservation_id"]
    old = client.get(f"/api/v1/orders/{original['order_id']}/").json()
    assert old["status"] == "SUPERSEDED"
    assert old["amount"] == "30.00" and old["currency"] == "USD"
    assert old["purchase_request_id"] == str(first.pk)
    assert Order.objects.filter(BLOCKING_ORDER).count() == 1
    assert Order.objects.count() == 2
    assert Reservation.objects.get().status == "HELD"
    assert inventory_redis_snapshot(redis_db) == inventory_before


@pytest.mark.parametrize(("status", "paid"), [
    (OrderStatus.PAID, True),
    (OrderStatus.RECONCILING, False),
    (OrderStatus.PENDING_PAYMENT, True),
])
def test_paid_or_reconciling_order_blocks_replacement(checkout, client, status, paid):
    _, buyer, purchase = checkout
    original = post_order(client, purchase.pk).json()
    Order.objects.filter(pk=original["order_id"]).update(status=status, paid_at=timezone.now() if paid else None)
    latest, _ = revise_purchase(purchase.pk, user_id=buyer.pk, idempotency_key=uuid4())
    response = post_order(client, latest.pk)
    assert (response.status_code, response.json()) == (409, {"code": "ACTIVE_ORDER_EXISTS"})
    assert Order.objects.get().status == status


def test_replay_survives_quote_expiry_and_inventory_outage(checkout, client, settings, monkeypatch):
    _, _, purchase = checkout
    key = uuid4()
    initial = post_order(client, purchase.pk, key=key)
    assert initial.status_code == 201
    later = purchase.quote_expires_at + timedelta(seconds=1)
    monkeypatch.setattr(timezone, "now", lambda: later)
    settings.INVENTORY_REDIS_URL = "redis://127.0.0.1:1/4"
    settings.INVENTORY_REDIS_TIMEOUT = 0.2
    assert post_order(client, purchase.pk, key=key).status_code == 200
    assert post_order(client, purchase.pk).json() == initial.json()
    different = post_order(client, purchase.pk, key=uuid4())
    assert (different.status_code, different.json()) == (409, {"code": "ORDER_ALREADY_EXISTS"})
    assert Order.objects.count() == 1


@pytest.mark.parametrize("with_key", [False, True])
def test_repeated_creation_returns_the_original_order(checkout, client, with_key):
    _, _, purchase = checkout
    key = uuid4() if with_key else None
    first = post_order(client, purchase.pk, key=key)
    replay = post_order(client, purchase.pk, key=key)
    assert first.status_code == 201 and replay.status_code == 200
    assert first.json() == replay.json()
    assert Order.objects.count() == 1


def test_order_deadline_is_capped_by_the_reservation(checkout, client, settings):
    _, _, purchase = checkout
    settings.ORDER_PAYMENT_TTL = 1200
    response = post_order(client, purchase.pk)
    assert response.status_code == 201
    assert Order.objects.get().expires_at == purchase.reservation.expires_at


@pytest.mark.parametrize(("reason", "code"), [
    ("quote", "QUOTE_EXPIRED"),
    ("lease", "RESERVATION_EXPIRED"),
    ("released", "RESERVATION_NOT_HELD"),
    ("expired", "RESERVATION_EXPIRED"),
    ("superseded", "PURCHASE_REQUEST_NOT_CURRENT"),
])
def test_creation_rejects_ineligible_purchase_or_reservation(checkout, client, monkeypatch, reason, code):
    _, buyer, purchase = checkout
    if reason == "quote":
        instant = purchase.quote_expires_at
        monkeypatch.setattr(timezone, "now", lambda: instant)
    elif reason == "lease":
        instant = purchase.reservation.expires_at
        monkeypatch.setattr(timezone, "now", lambda: instant)
    elif reason == "released":
        release_reservation(purchase.reservation_id)
    elif reason == "expired":
        Reservation.objects.filter(pk=purchase.reservation_id).update(status="EXPIRED")
    else:
        revise_purchase(purchase.pk, user_id=buyer.pk, idempotency_key=uuid4())

    response = post_order(client, purchase.pk)
    assert (response.status_code, response.json()) == (409, {"code": code})
    assert not Order.objects.exists()


def test_quote_must_still_be_valid_after_redis_inspection(checkout, client, monkeypatch):
    _, _, purchase = checkout
    inspect_hold = Inventory.inspect_hold

    def inspect_then_cross_deadline(engine, reservation_id):
        observed = inspect_hold(engine, reservation_id)
        monkeypatch.setattr(timezone, "now", lambda: purchase.quote_expires_at)
        return observed

    monkeypatch.setattr(Inventory, "inspect_hold", inspect_then_cross_deadline)
    response = post_order(client, purchase.pk)
    assert (response.status_code, response.json()) == (409, {"code": "QUOTE_EXPIRED"})
    assert not Order.objects.exists()


def test_creation_fails_closed_when_inventory_redis_is_unavailable(checkout, client, settings):
    _, _, purchase = checkout
    settings.INVENTORY_REDIS_URL = "redis://127.0.0.1:1/4"
    settings.INVENTORY_REDIS_TIMEOUT = 0.2
    response = post_order(client, purchase.pk)
    assert (response.status_code, response.json()) == (503, {"code": "INVENTORY_UNAVAILABLE"})
    assert not Order.objects.exists()


def test_owner_scope_and_no_client_side_order_mutation(checkout, client):
    _, _, purchase = checkout
    order = post_order(client, purchase.pk).json()
    _, other_user, other_purchase = open_checkout("other-order")
    other = Client()
    other.force_login(other_user)
    other_order = post_order(other, other_purchase.pk).json()
    detail = client.get(f"/api/v1/orders/{order['order_id']}/")
    assert detail.status_code == 200 and detail.json() == order
    assert detail.json()["purchase_request"]["product_name"] == "Standard"
    listed = client.get("/api/v1/orders/").json()
    assert listed["count"] == 1 and listed["results"] == [order]
    assert client.get(f"/api/v1/orders/{other_order['order_id']}/").status_code == 404
    assert post_order(other, purchase.pk).json()["code"] == "PURCHASE_REQUEST_NOT_FOUND"
    assert post_order(other, uuid4()).json()["code"] == "PURCHASE_REQUEST_NOT_FOUND"
    for field in ("amount", "currency", "status", "purchase_request_id"):
        assert post_order(client, purchase.pk, data={field: "would-be-edit"}).status_code == 400
    assert client.patch(f"/api/v1/orders/{order['order_id']}/", {}).status_code == 405


def test_session_and_csrf_for_creation_and_queries(checkout):
    _, buyer, purchase = checkout
    client = Client(enforce_csrf_checks=True)
    assert post_order(client, purchase.pk).status_code == 403
    assert client.get("/api/v1/orders/").status_code == 403
    client.force_login(buyer)
    assert post_order(client, purchase.pk).status_code == 403

    csrf_request = RequestFactory().get("/")
    token = get_token(csrf_request)
    client.cookies["csrftoken"] = csrf_request.META["CSRF_COOKIE"]
    assert post_order(client, purchase.pk, headers={"X-CSRFToken": token}).status_code == 201


@pytest.mark.parametrize("same_version", [True, False])
def test_concurrent_order_creation_has_one_blocking_order(checkout, same_version):
    _, buyer, first = checkout
    second = first if same_version else revise_purchase(first.pk, user_id=buyer.pk, idempotency_key=uuid4())[0]
    start = Barrier(2)

    def place(version_id):
        db = connections["default"]
        try:
            db.ensure_connection()
            pid = db.connection.info.backend_pid
            start.wait(timeout=10)
            try:
                order, created = create_order(version_id, user_id=buyer.pk)
            except OrderError as error:
                return pid, None, error.code
            return pid, order.pk, "created" if created else "replayed"
        finally:
            db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(place, (first.pk, second.pk)))
    assert len({pid for pid, _, _ in results}) == 2
    expected = ["created", "replayed"] if same_version else ["PURCHASE_REQUEST_NOT_CURRENT", "created"]
    assert sorted(result for _, _, result in results) == expected
    order = Order.objects.get()
    assert order.purchase_request_id == second.pk
    assert {order_id for _, order_id, _ in results if order_id is not None} == {order.pk}
    assert Order.objects.filter(BLOCKING_ORDER, reservation_id=first.reservation_id).count() == 1


def test_database_rejects_duplicate_order_and_wrong_frozen_terms(checkout, client):
    _, buyer, first = checkout
    first_order = Order.objects.get(pk=post_order(client, first.pk).json()["order_id"])
    latest, _ = revise_purchase(first.pk, user_id=buyer.pk, idempotency_key=uuid4())
    base = {
        "purchase_request": latest, "reservation_id": latest.reservation_id,
        "amount": latest.final_amount, "currency": latest.target_currency, "expires_at": first_order.expires_at,
        "status": OrderStatus.SUPERSEDED,
    }
    for fields, constraint in (
        ({"purchase_request": first}, "orders_order_purchase_request_id_key"),
        ({"status": OrderStatus.PENDING_PAYMENT}, "order_one_active_reservation"),
        ({"amount": Decimal("0.50")}, "order_purchase_terms_fk"),
        ({"currency": "EUR"}, "order_purchase_terms_fk"),
    ):
        with pytest.raises(IntegrityError) as error, transaction.atomic():
            Order.objects.create(**(base | fields))
        assert error.value.__cause__.diag.constraint_name == constraint

    _, _, other = open_checkout("mismatched-reservation")
    with pytest.raises(IntegrityError) as error, transaction.atomic():
        Order.objects.create(**(base | {"reservation_id": other.reservation_id}))
    assert error.value.__cause__.diag.constraint_name == "order_purchase_terms_fk"

    for fields in ({"amount": Decimal("0.50")}, {"currency": "EUR"}, {"purchase_request_id": latest.pk}):
        with pytest.raises(IntegrityError, match="immutable"), transaction.atomic():
            Order.objects.filter(pk=first_order.pk).update(**fields)
    assert Order.objects.get().purchase_request_id == first.pk


def test_failed_replacement_rolls_back_old_order_retirement(checkout, client, monkeypatch):
    _, buyer, purchase = checkout
    first = post_order(client, purchase.pk).json()
    latest, _ = revise_purchase(purchase.pk, user_id=buyer.pk, idempotency_key=uuid4())
    insert = Order.objects.create

    def fail_insert(**kwargs):
        assert Order.objects.get(pk=first["order_id"]).status == "SUPERSEDED"
        return insert(**(kwargs | {"currency": "EUR"}))

    monkeypatch.setattr(Order.objects, "create", fail_insert)
    response = post_order(client, latest.pk)
    assert (response.status_code, response.json()) == (503, {"code": "DATABASE_UNAVAILABLE"})
    assert Order.objects.get(pk=first["order_id"]).status == "PENDING_PAYMENT"
    assert Order.objects.count() == 1
