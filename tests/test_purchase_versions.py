import io
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
from threading import Barrier
from uuid import UUID, uuid4

import pytest
from django.contrib.auth import get_user_model
from django.db import IntegrityError, connections, transaction
from django.test import Client
from django.utils import timezone

from inventory.models import Reservation, TicketType
from inventory.reservation_service import release_reservation
from inventory.services import Inventory
from purchases import quotes
from purchases.models import PurchaseRequest
from purchases.services import revise_purchase
from test_inventory import (
    disable_broker_publish, inventory_redis_snapshot, journal_reserve, open_ticket, redis_db, wait_for_due,
)


pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def checkout(redis_db, settings, client):
    settings.TICKET_PRICE_CURRENCY = "USD"
    settings.OPEN_EXCHANGE_RATES_APP_ID = ""
    ticket, user = open_ticket()
    hold = journal_reserve(ticket, user, uuid4(), 2, ttl_ms=900_000)
    client.force_login(user)
    return ticket, user, hold["reservation_id"]


def initial(client, reservation_id, body=None, key=None):
    return client.post(
        f"/api/v1/reservations/{reservation_id}/purchase-requests/",
        {"target_currency": "USD"} if body is None else body, content_type="application/json",
        headers={"Idempotency-Key": str(key or uuid4())},
    )


def revise(client, request_id, body=None, key=None):
    return client.post(
        f"/api/v1/purchase-requests/{request_id}/revisions/",
        {} if body is None else body, content_type="application/json", headers={"Idempotency-Key": str(key or uuid4())},
    )


@pytest.fixture
def fx_feed(monkeypatch, settings):
    settings.OPEN_EXCHANGE_RATES_APP_ID = "test-token"
    feed = {"timestamp": int(timezone.now().timestamp()), "base": "USD", "rates": {"EUR": 0.75, "JPY": 150.25}}
    calls = []

    def respond(request, *, timeout):
        assert request.full_url == quotes.LATEST_RATES_URL and timeout == 2
        assert request.get_header("Authorization") == "Token test-token"
        assert not connections["default"].in_atomic_block
        calls.append(request)
        return io.BytesIO(json.dumps(feed).encode())

    monkeypatch.setattr(quotes, "urlopen", respond)
    return feed, calls


def test_initial_and_history_use_one_hold_and_lock_original_product(checkout, client, fx_feed, redis_db):
    ticket, _, rid = checkout
    engine = Inventory(ticket.pk)
    assert engine.available() == 8
    inventory_before = inventory_redis_snapshot(redis_db)
    first = initial(client, rid)
    assert first.status_code == 201
    p1 = first.json()
    assert p1["final_amount"] == "30.00"
    assert p1["original_currency"] == "USD"
    assert p1["rate_source"] == "SAME_CURRENCY"
    assert first["Cache-Control"] == "private, no-store"
    assert TicketType.objects.filter(pk=ticket.pk).update(price="105.00", name="New name") == 1

    second = revise(client, p1["request_id"], {"target_currency": "EUR"})
    assert second.status_code == 201
    p2 = second.json()
    assert p2["previous_request_id"] == p1["request_id"]
    assert p2["product_name"] == "Standard"
    assert p2["original_unit_price"] == "15.00" and p2["original_currency"] == "USD"
    assert p2["exchange_rate"] == "0.750000000000" and p2["final_amount"] == "22.50"
    assert p2["rate_source"] == "OPEN_EXCHANGE_RATES" and p2["rounding_mode"] == "ROUND_HALF_UP"
    assert p2["quantity"] == 2 and p2["ticket_type_id"] == ticket.pk

    third = revise(client, p1["request_id"])
    assert third.status_code == 201
    p3 = third.json()
    assert p3["request_id"] not in (p2["request_id"], p1["request_id"])
    assert p3["previous_request_id"] == p2["request_id"] and p3["source_request_id"] == p1["request_id"]
    assert p3["target_currency"] == "USD" and p3["final_amount"] == "30.00"
    assert [row.status for row in PurchaseRequest.objects.order_by("revision_number")] == [
        "SUPERSEDED", "SUPERSEDED", "CURRENT",
    ]
    assert {str(row.reservation_id) for row in PurchaseRequest.objects.all()} == {rid}
    assert PurchaseRequest.objects.get(pk=p2["request_id"]).final_amount == Decimal("22.50")
    assert Reservation.objects.count() == 1 and engine.available() == 8
    assert inventory_redis_snapshot(redis_db) == inventory_before


def test_owner_scope_and_csrf(checkout, client):
    _, user, rid = checkout
    assert initial(Client(), rid).status_code == 403
    csrf = Client(enforce_csrf_checks=True)
    csrf.force_login(user)
    assert initial(csrf, rid).status_code == 403
    purchase = initial(client, rid).json()
    other = Client()
    other.force_login(get_user_model().objects.create_user(username="other-buyer"))
    assert initial(other, rid).json()["code"] == "RESERVATION_NOT_FOUND"
    assert revise(other, purchase["request_id"]).json()["code"] == "PURCHASE_REQUEST_NOT_FOUND"
    assert PurchaseRequest.objects.count() == 1


@pytest.mark.parametrize(("data", "code"), [
    ({"quantity": 3}, "INVENTORY_CHANGE_REQUIRED"),
    ({"ticket_type_id": 25}, "INVENTORY_CHANGE_REQUIRED"),
    ({"exchange_rate": 0.1}, "INVALID_REQUEST"),
    ({"final_amount": "0.01"}, "INVALID_REQUEST"),
])
def test_client_cannot_supply_inventory_or_quote_totals(checkout, client, data, code):
    _, _, rid = checkout
    assert initial(client, rid, {"target_currency": "USD", **data}).json()["code"] == code
    version = initial(client, rid).json()
    assert revise(client, version["request_id"], data).json()["code"] == code
    assert PurchaseRequest.objects.count() == 1


def test_database_rejects_snapshot_mutation_reactivation_and_deletion(checkout, client):
    _, _, rid = checkout
    first = initial(client, rid).json()
    second = revise(client, first["request_id"]).json()
    assert first["status"] == second["status"] == "CURRENT"
    history = PurchaseRequest.objects.filter(pk=first["request_id"])
    for fields in ({"final_amount": Decimal(0)}, {"product_name": "changed"}, {"status": "CURRENT"}):
        with pytest.raises(IntegrityError), transaction.atomic():
            history.update(**fields)
    with pytest.raises(IntegrityError), transaction.atomic():
        PurchaseRequest.objects.filter(pk=second["request_id"]).delete()
    assert history.get().status == "SUPERSEDED"
    assert history.get().final_amount == Decimal("30.00")


@pytest.mark.parametrize("same_key", [False, True])
def test_concurrent_revisions_are_linear_and_idempotent(checkout, client, same_key):
    _, user, rid = checkout
    p1 = UUID(initial(client, rid).json()["request_id"])
    keys = [uuid4(), uuid4()]
    if same_key:
        keys[1] = keys[0]
    start = Barrier(2)

    def revise_in_worker(key):
        try:
            start.wait(timeout=5)
            version, created = revise_purchase(p1, user_id=user.pk, idempotency_key=key)
            return version.pk, created
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(revise_in_worker, keys))
    expected = 1 if same_key else 2
    assert len({pk for pk, _ in results}) == sum(created for _, created in results) == expected
    versions = list(PurchaseRequest.objects.order_by("revision_number"))
    assert [v.revision_number for v in versions] == list(range(1, expected + 2))
    assert [v.previous_request_id for v in versions] == [None] + [v.pk for v in versions[:-1]]
    assert PurchaseRequest.objects.filter(status="CURRENT").count() == 1


def test_initial_and_revision_replay_are_bound_to_operation_inputs(checkout, client, fx_feed):
    _, _, rid = checkout
    key = uuid4()
    p1 = initial(client, rid, key=key)
    assert initial(client, rid, key=key).status_code == 200
    assert initial(client, rid).json()["code"] == "PURCHASE_REQUEST_EXISTS"
    assert revise(client, p1.json()["request_id"], key=key).json()["code"] == "IDEMPOTENCY_CONFLICT"
    version_key = uuid4()
    p2 = revise(client, p1.json()["request_id"], {"target_currency": "EUR"}, key=version_key)
    replay = revise(client, p1.json()["request_id"], {"target_currency": "EUR"}, key=version_key)
    assert replay.status_code == 200 and replay.json()["request_id"] == p2.json()["request_id"]
    assert revise(client, p1.json()["request_id"], {"target_currency": "JPY"}, key=version_key).json()["code"] == (
        "IDEMPOTENCY_CONFLICT"
    )
    assert len(fx_feed[1]) == 1


@pytest.mark.parametrize("fault", ["released", "concurrent-release", "expired", "redis-mismatch", "expiry-index"])
def test_new_revisions_require_the_same_live_reservation(checkout, client, redis_db, monkeypatch, fault):
    ticket, _, rid = checkout
    p1 = initial(client, rid).json()
    engine = Inventory(ticket.pk)
    if fault == "released":
        release_reservation(rid)
        code = "RESERVATION_INACTIVE"
    elif fault == "concurrent-release":
        get_rate = quotes.get_rate

        def release_during_quote(*args):
            release_reservation(rid)
            return get_rate(*args)

        monkeypatch.setattr(quotes, "get_rate", release_during_quote)
        code = "RESERVATION_INACTIVE"
    elif fault == "expired":
        later = timezone.now() + timedelta(minutes=16)
        monkeypatch.setattr(timezone, "now", lambda: later)
        code = "RESERVATION_EXPIRED"
    elif fault == "redis-mismatch":
        raw = json.loads(redis_db.hget(engine.keys[1], rid))
        redis_db.hset(engine.keys[1], rid, json.dumps({**raw, "quantity": 1}))
        code = "INVENTORY_STATE_CONFLICT"
    else:
        redis_db.zrem(engine.keys[2], rid)
        code = "INVENTORY_STATE_CONFLICT"
    assert revise(client, p1["request_id"]).json()["code"] == code
    assert PurchaseRequest.objects.get().status == "CURRENT"


def test_requote_after_expiry_is_a_new_immutable_revision(checkout, client, monkeypatch):
    _, _, rid = checkout
    key = uuid4()
    p1 = initial(client, rid, key=key).json()
    first = PurchaseRequest.objects.get(pk=p1["request_id"])
    assert first.quote_expires_at - first.quoted_at == timedelta(minutes=5)
    later = first.quote_expires_at + timedelta(seconds=1)
    monkeypatch.setattr(timezone, "now", lambda: later)
    replay = initial(client, rid, key=key)
    assert replay.status_code == 200 and replay.json()["quote_expired"] is True
    second = revise(client, p1["request_id"])
    assert second.status_code == 201 and second.json()["quote_expired"] is False
    first.refresh_from_db()
    assert first.quote_expires_at.isoformat() == p1["quote_expires_at"]
    assert first.final_amount == Decimal("30.00")


def test_provider_timestamp_limits_quote_and_stale_rate_preserves_current(checkout, client, fx_feed):
    _, _, rid = checkout
    feed, _ = fx_feed
    feed["timestamp"] -= 6900
    p1 = initial(client, rid, {"target_currency": "JPY"}).json()
    first = PurchaseRequest.objects.get(pk=p1["request_id"])
    assert 0 < (first.quote_expires_at - first.quoted_at).total_seconds() < 300
    assert first.quote_expires_at == first.rate_at + quotes.MAX_RATE_AGE
    assert p1["final_amount"] == "4508" and p1["currency_places"] == 0
    feed["timestamp"] -= 400
    assert revise(client, p1["request_id"]).json()["code"] == "QUOTE_UNAVAILABLE"
    assert PurchaseRequest.objects.get().status == "CURRENT"


def test_cross_currency_fails_closed_without_provider_credentials(checkout, client):
    _, _, rid = checkout
    response = initial(client, rid, {"target_currency": "EUR"})
    assert response.status_code == 503 and response.json()["code"] == "QUOTE_UNAVAILABLE"
    assert not PurchaseRequest.objects.exists()


def test_quote_is_capped_by_reservation_deadline(checkout, client):
    ticket, user, _ = checkout
    hold = journal_reserve(ticket, user, uuid4(), 1, ttl_ms=120_000)
    first = initial(client, hold["reservation_id"])
    assert first.status_code == 201
    version = PurchaseRequest.objects.get(pk=first.json()["request_id"])
    assert version.quote_expires_at == version.reservation.expires_at


def test_cross_currency_rates_calculate_from_base_and_are_decimal(checkout, client, settings, fx_feed):
    _, _, rid = checkout
    settings.TICKET_PRICE_CURRENCY = "EUR"
    first = initial(client, rid, {"target_currency": "JPY"})
    assert first.status_code == 201
    assert first.json()["exchange_rate"] == "200.333333333333"
    assert first.json()["final_amount"] == "6010"


def test_currency_configuration_is_required_for_first_version(checkout, client, settings):
    _, _, rid = checkout
    settings.TICKET_PRICE_CURRENCY = ""
    response = initial(client, rid)
    assert response.status_code == 503 and response.json()["code"] == "QUOTE_UNAVAILABLE"


def test_redis_time_rejects_an_expired_hold_even_if_application_clock_is_behind(checkout, client, monkeypatch):
    ticket, user, _ = checkout
    hold = journal_reserve(ticket, user, uuid4(), 1, ttl_ms=30)
    rid = hold["reservation_id"]
    wait_for_due(Inventory(ticket.pk), rid)
    reservation = Reservation.objects.get(pk=rid)
    before = reservation.expires_at - timedelta(seconds=1)
    monkeypatch.setattr(timezone, "now", lambda: before)
    assert initial(client, rid).json()["code"] == "RESERVATION_EXPIRED"
    assert not PurchaseRequest.objects.exists()


def test_version_creation_fails_closed_when_inventory_redis_is_unavailable(checkout, client, settings):
    _, _, rid = checkout
    p1 = initial(client, rid).json()
    settings.INVENTORY_REDIS_URL = "redis://127.0.0.1:1/4"
    settings.INVENTORY_REDIS_TIMEOUT = 0.2
    response = revise(client, p1["request_id"])
    assert response.status_code == 503 and response.json()["code"] == "INVENTORY_UNAVAILABLE"
    assert PurchaseRequest.objects.get().status == "CURRENT"
