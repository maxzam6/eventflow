from unittest.mock import Mock
from uuid import uuid4

import pytest
from django.contrib.auth import get_user_model
from django.db import DatabaseError
from django.middleware.csrf import get_token
from django.test import RequestFactory, override_settings
from django.urls import reverse
from django.utils import timezone
from rest_framework.test import APIClient

from inventory import recovery, reservation_service, services
from inventory.coordination import InventoryPaused
from inventory.models import InventoryControl, Reservation, ReservationExpiryIntent
from orders import views
from orders.models import Order, OrderReleaseIntent
from orders.services import OrderCancellationResult, OrderCancellationStatus, create_order
from test_inventory import disable_broker_publish, inventory_redis_snapshot, redis_db
from test_order_cancellation import _assert_expired
from test_orders import open_checkout
from test_release_intents import _set_test_deadline


pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def checkout(redis_db, settings):
    settings.TICKET_PRICE_CURRENCY = "USD"
    ticket, buyer, purchase = open_checkout("cancel-api")
    order, _ = create_order(purchase.pk, user_id=buyer.pk)
    return services.Inventory(ticket.pk), buyer, order


@pytest.fixture
def client(checkout):
    client = APIClient()
    client.force_login(checkout[1])
    return client


def _cancel_url(order_id):
    return reverse("order-cancel", kwargs={"order_id": order_id})


def _post_cancel(client, order, **headers):
    return client.post(_cancel_url(order.pk), {}, format="json", **headers)


def _assert_response(response, status, payload):
    assert response.status_code == status
    assert response["Cache-Control"] == "private, no-store"
    assert response.json() == payload


def _assert_cancelled(engine, order, intent):
    order.refresh_from_db()
    intent.refresh_from_db()
    assert (order.status, order.reservation.status, intent.status) == ("CANCELLED", "RELEASED", "APPLIED")
    assert OrderReleaseIntent.objects.get(order=order).pk == intent.pk
    live = engine.inspect_hold(order.reservation_id)
    assert live["status"] == "RELEASED" and live["operation_id"] == str(intent.pk)
    assert "expiry_score" not in live
    assert engine.available() == 10


def _assert_dispatching(engine, order, *, stock_credited):
    order.refresh_from_db()
    intent = OrderReleaseIntent.objects.get(order=order)
    assert (order.status, order.reservation.status, intent.status) == ("PENDING_PAYMENT", "HELD", "DISPATCHING")
    live = engine.inspect_hold(order.reservation_id)
    if stock_credited:
        assert live["status"] == "RELEASED" and live["operation_id"] == str(intent.pk)
        assert "expiry_score" not in live
    else:
        assert live["status"] == "HELD" and "operation_id" not in live
        assert live["expiry_score"] == live["expires_at_ms"]
    assert engine.available() == (10 if stock_credited else 8)
    return intent


def test_cancel_and_replay_return_owned_cancelled_order_and_original_uuid(client, checkout, redis_db):
    engine, _, order = checkout

    first = _post_cancel(client, order)
    intent = OrderReleaseIntent.objects.get(order=order)
    order_data = client.get(reverse("order-detail", kwargs={"order_id": order.pk})).json()
    assert order_data["order_id"] == str(order.pk) and order_data["status"] == "CANCELLED"
    expected = {"code": "CANCELLED", "order": order_data, "operation_id": str(intent.pk)}
    _assert_response(first, 200, expected)
    _assert_cancelled(engine, order, intent)

    snapshot = inventory_redis_snapshot(redis_db)
    _assert_response(_post_cancel(client, order), 200, expected)
    _assert_cancelled(engine, order, intent)
    assert inventory_redis_snapshot(redis_db) == snapshot


def test_cancelled_order_without_release_intent_is_a_conflict(client, checkout, redis_db, monkeypatch):
    engine, _, order = checkout
    assert reservation_service.release_reservation(order.reservation_id) == "RELEASED"
    Order.objects.filter(pk=order.pk).update(status="CANCELLED")
    before = inventory_redis_snapshot(redis_db)

    def unexpected_release(*args, **kwargs):
        pytest.fail("An inconsistent cancellation must not release inventory again")

    monkeypatch.setattr(services.Inventory, "release", unexpected_release)
    _assert_response(_post_cancel(client, order), 409, {"code": "ORDER_CANCELLATION_CONFLICT"})

    order.refresh_from_db()
    assert (order.status, order.reservation.status) == ("CANCELLED", "RELEASED")
    assert not OrderReleaseIntent.objects.filter(order=order).exists()
    assert inventory_redis_snapshot(redis_db) == before
    assert engine.available() == 10


@pytest.mark.parametrize("already_expired", [False, True])
def test_expiry_returns_conflict_and_never_cancellation(client, checkout, redis_db, already_expired):
    engine, _, order = checkout
    _set_test_deadline(engine, order, redis_db, offset_ms=-1_000)
    if already_expired:
        assert reservation_service.expire_reservation(order.reservation_id) == "EXPIRED"

    first = _post_cancel(client, order)

    operation_id = None
    if already_expired:
        assert not OrderReleaseIntent.objects.filter(order=order).exists()
    else:
        intent = OrderReleaseIntent.objects.get(order=order)
        assert (intent.status, intent.rejection_reason) == ("REJECTED", "DEADLINE_PASSED")
        operation_id = str(intent.pk)
    expected = {"code": "ORDER_EXPIRED", "order_id": str(order.pk), "operation_id": operation_id}
    _assert_response(first, 409, expected)
    _assert_expired(engine, order)
    after = inventory_redis_snapshot(redis_db)
    _assert_response(_post_cancel(client, order), 409, expected)
    assert inventory_redis_snapshot(redis_db) == after


@pytest.mark.parametrize(("status", "paid", "code"), [
    ("PAID", False, "ORDER_ALREADY_PAID"),
    ("PENDING_PAYMENT", True, "ORDER_ALREADY_PAID"),
    ("RECONCILING", False, "ORDER_RECONCILING"),
    ("SUPERSEDED", False, "ORDER_SUPERSEDED"),
])
def test_ineligible_order_returns_specific_conflict(client, checkout, redis_db, status, paid, code):
    _, _, order = checkout
    Order.objects.filter(pk=order.pk).update(status=status, paid_at=timezone.now() if paid else None)
    before = inventory_redis_snapshot(redis_db)

    _assert_response(_post_cancel(client, order), 409, {"code": code})

    order.refresh_from_db()
    assert order.status == status and order.reservation.status == "HELD"
    assert not OrderReleaseIntent.objects.filter(order=order).exists()
    assert inventory_redis_snapshot(redis_db) == before


@pytest.mark.parametrize("rejected", [False, True])
def test_rejected_intent_and_conflicting_ledger_have_stable_codes(client, checkout, redis_db, rejected):
    _, _, order = checkout
    if rejected:
        OrderReleaseIntent.objects.create(operation_id=uuid4(), order=order, status="REJECTED")
        expected = "ORDER_CANCELLATION_REJECTED"
    else:
        Reservation.objects.filter(pk=order.reservation_id).update(status="CONSUMED")
        expected = "ORDER_CANCELLATION_CONFLICT"
    before = inventory_redis_snapshot(redis_db)

    _assert_response(_post_cancel(client, order), 409, {"code": expected})

    order.refresh_from_db()
    assert order.status == "PENDING_PAYMENT"
    assert order.reservation.status == ("HELD" if rejected else "CONSUMED")
    assert OrderReleaseIntent.objects.filter(order=order).count() == int(rejected)
    assert inventory_redis_snapshot(redis_db) == before


@pytest.mark.parametrize("lost_reply", [False, True])
def test_inventory_unavailable_leaves_unconfirmed_operation_for_retry(
    client, checkout, redis_db, monkeypatch, lost_reply,
):
    engine, _, order = checkout
    if lost_reply:
        release = services.Inventory.release

        def lose_reply(*args, **kwargs):
            assert release(*args, **kwargs)["status"] == "RELEASED"
            raise services.InventoryUnavailable("Injected lost release reply")

        monkeypatch.setattr(services.Inventory, "release", lose_reply)
        response = _post_cancel(client, order)
    else:
        with override_settings(INVENTORY_REDIS_URL="redis://127.0.0.1:1/4", INVENTORY_REDIS_TIMEOUT=0.1):
            response = _post_cancel(client, order)
    _assert_response(response, 503, {"code": "INVENTORY_UNAVAILABLE"})
    intent = _assert_dispatching(engine, order, stock_credited=lost_reply)
    snapshot = inventory_redis_snapshot(redis_db)

    _assert_response(_post_cancel(client, order), 202, {
        "code": "ORDER_TRANSITION_PENDING", "order_id": str(order.pk), "operation_id": str(intent.pk),
    })
    _assert_dispatching(engine, order, stock_credited=lost_reply)
    assert inventory_redis_snapshot(redis_db) == snapshot

    if lost_reply:
        assert recovery.rebuild_inventory(confirm=True)["reconciled_releases"] == 1
        replay = _post_cancel(client, order)
        assert replay.status_code == 200 and replay.json()["operation_id"] == str(intent.pk)
        _assert_cancelled(engine, order, intent)


@pytest.mark.parametrize("requires_recovery", [False, True])
def test_incomplete_expiry_returns_pending_or_recovery_required(
    client, checkout, redis_db, monkeypatch, requires_recovery,
):
    engine, _, order = checkout
    _set_test_deadline(engine, order, redis_db, offset_ms=-1_000)
    with monkeypatch.context() as patch:
        if requires_recovery:
            patch.setattr(services.Inventory, "expire", lambda *args, **kwargs: {"status": "NOT_DUE"})
        else:
            patch.setattr(reservation_service, "expire_reservation", lambda *args, **kwargs: "NOT_DUE")
        response = _post_cancel(client, order)

    intent = OrderReleaseIntent.objects.get(order=order)
    order.refresh_from_db()
    assert (order.status, order.reservation.status) == ("PENDING_PAYMENT", "HELD")
    assert (intent.status, intent.rejection_reason) == ("REJECTED", "DEADLINE_PASSED")
    live = engine.inspect_hold(order.reservation_id)
    assert live["status"] == "HELD" and live["expiry_score"] == live["expires_at_ms"]
    assert engine.available() == 8
    if requires_recovery:
        _assert_response(response, 503, {"code": "INVENTORY_RECOVERY_REQUIRED"})
        expiry = ReservationExpiryIntent.objects.get(reservation_id=order.reservation_id)
        assert expiry.status == "DISPATCHING"
        before = inventory_redis_snapshot(redis_db)
        _assert_response(_post_cancel(client, order), 503, {"code": "INVENTORY_RECOVERY_REQUIRED"})
        assert inventory_redis_snapshot(redis_db) == before
        assert recovery.rebuild_inventory(confirm=True)["reconciled_expiry_intents"] == 1
    else:
        _assert_response(response, 202, {
            "code": "ORDER_TRANSITION_PENDING", "order_id": str(order.pk), "operation_id": str(intent.pk),
        })
        assert not ReservationExpiryIntent.objects.filter(reservation_id=order.reservation_id).exists()
    _assert_response(_post_cancel(client, order), 409, {
        "code": "ORDER_EXPIRED", "order_id": str(order.pk), "operation_id": str(intent.pk),
    })
    _assert_expired(engine, order)


def test_paused_inventory_returns_unavailable_without_an_intent(client, checkout, redis_db):
    _, _, order = checkout
    InventoryControl.objects.create(pk=1, writes_paused=True)
    before = inventory_redis_snapshot(redis_db)

    _assert_response(_post_cancel(client, order), 503, {"code": "INVENTORY_PAUSED"})

    assert not OrderReleaseIntent.objects.filter(order=order).exists()
    order.refresh_from_db()
    assert (order.status, order.reservation.status) == ("PENDING_PAYMENT", "HELD")
    assert inventory_redis_snapshot(redis_db) == before


def _recover_interrupted_cancellation(client, engine, order, intent, redis_db, monkeypatch, *, stock_credited):
    before = inventory_redis_snapshot(redis_db)
    gate = engine.keys[4]
    original_receipt = engine.inspect_hold(order.reservation_id)
    _assert_response(_post_cancel(client, order), 202, {
        "code": "ORDER_TRANSITION_PENDING", "order_id": str(order.pk), "operation_id": str(intent.pk),
    })
    preview = recovery.rebuild_inventory()
    assert preview["pending_releases"] == 1
    assert preview["reconciled_releases"] == int(stock_credited)
    assert preview["available_by_ticket_type"][engine.ticket_type_id] == 8
    assert _assert_dispatching(engine, order, stock_credited=stock_credited).pk == intent.pk
    assert inventory_redis_snapshot(redis_db) == before
    assert not InventoryControl.objects.filter(writes_paused=True).exists()
    assert redis_db.get(gate) is None

    verify = recovery._verify_plan
    verified = []

    def verify_with_gates(redis, plan):
        assert InventoryControl.objects.get(pk=1).writes_paused
        assert redis.get(gate) == "rebuilding"
        with pytest.raises(InventoryPaused):
            engine.available()
        verify(redis, plan)
        verified.append(True)

    with monkeypatch.context() as patch:
        patch.setattr(recovery, "_verify_plan", verify_with_gates)
        result = recovery.rebuild_inventory(confirm=True)
    assert verified == [True]
    assert (result["pending_releases"], result["reconciled_releases"]) == (0, 1)
    assert not InventoryControl.objects.get(pk=1).writes_paused
    assert redis_db.get(gate) is None

    after = inventory_redis_snapshot(redis_db)
    order_data = client.get(reverse("order-detail", kwargs={"order_id": order.pk})).json()
    _assert_response(_post_cancel(client, order), 200, {
        "code": "CANCELLED", "order": order_data, "operation_id": str(intent.pk),
    })
    assert order_data["status"] == "CANCELLED"
    _assert_cancelled(engine, order, intent)
    assert inventory_redis_snapshot(redis_db) == after
    if stock_credited:
        live = engine.inspect_hold(order.reservation_id)
        assert live["release_decision_at_ms"] == original_receipt["release_decision_at_ms"]


def test_database_error_after_redis_release_does_not_report_success(client, checkout, redis_db, monkeypatch):
    engine, _, order = checkout

    def fail_confirmation(*args, **kwargs):
        raise DatabaseError("Injected confirmation failure")

    with monkeypatch.context() as patch:
        patch.setattr(Order, "save", fail_confirmation)
        _assert_response(_post_cancel(client, order), 503, {"code": "DATABASE_UNAVAILABLE"})

    intent = _assert_dispatching(engine, order, stock_credited=True)
    _recover_interrupted_cancellation(client, engine, order, intent, redis_db, monkeypatch, stock_credited=True)


def test_success_is_checked_against_current_order_before_serializing(client, checkout, monkeypatch):
    _, _, order = checkout

    def stale_result(order_id, *, user_id):
        return OrderCancellationResult(OrderCancellationStatus.CANCELLED, order_id, uuid4())

    monkeypatch.setattr(views, "cancel_order", stale_result)
    _assert_response(_post_cancel(client, order), 409, {"code": "ORDER_CANCELLATION_CONFLICT"})


def test_unexpected_failure_is_a_logged_non_cacheable_server_error(client, checkout, monkeypatch):
    _, _, order = checkout

    def fail(*args, **kwargs):
        raise RuntimeError("Injected unexpected failure")

    logged = Mock(wraps=views.logger.exception)
    monkeypatch.setattr(views.logger, "exception", logged)
    monkeypatch.setattr(views, "cancel_order", fail)
    _assert_response(_post_cancel(client, order), 500, {"code": "INTERNAL_ERROR"})
    logged.assert_called_once_with("Unexpected order cancellation failure")


def test_anonymous_and_other_user_cannot_cancel(checkout, redis_db):
    _, _, order = checkout
    client = APIClient()
    before = inventory_redis_snapshot(redis_db)
    _assert_response(_post_cancel(client, order), 403, {"code": "LOGIN_REQUIRED"})
    other = get_user_model().objects.create_user(username="cancellation-api-other")
    client.force_login(other)
    foreign = _post_cancel(client, order)
    missing = client.post(_cancel_url(uuid4()), {}, format="json")

    for response in (foreign, missing):
        _assert_response(response, 404, {"code": "ORDER_NOT_FOUND"})
    assert foreign.content == missing.content
    assert not OrderReleaseIntent.objects.filter(order=order).exists()
    order.refresh_from_db()
    assert (order.status, order.reservation.status) == ("PENDING_PAYMENT", "HELD")
    assert inventory_redis_snapshot(redis_db) == before


@pytest.mark.parametrize(("body", "content_type"), [
    (b"", "application/json"),
    (b"{}", "text/plain"),
    (b"x=1", "application/x-www-form-urlencoded"),
    (b"{", "application/json"),
    (b'{"reason":"changed mind"}', "application/json"),
    (b"[]", "application/json"),
    (b"null", "application/json"),
    (b'""', "application/json"),
])
def test_invalid_body_is_rejected_before_any_state_change(client, checkout, redis_db, body, content_type):
    _, _, order = checkout
    before = inventory_redis_snapshot(redis_db)
    response = client.post(_cancel_url(order.pk), body, content_type=content_type)
    _assert_response(response, 400, {"code": "INVALID_REQUEST"})
    assert not OrderReleaseIntent.objects.filter(order=order).exists()
    order.refresh_from_db()
    assert (order.status, order.reservation.status) == ("PENDING_PAYMENT", "HELD")
    assert inventory_redis_snapshot(redis_db) == before


def test_get_is_method_not_allowed(client, checkout, redis_db):
    _, _, order = checkout
    before = inventory_redis_snapshot(redis_db)
    response = client.get(_cancel_url(order.pk))
    assert response.status_code == 405
    assert response["Cache-Control"] == "private, no-store"
    assert not OrderReleaseIntent.objects.filter(order=order).exists()
    assert inventory_redis_snapshot(redis_db) == before


def test_cancel_requires_session_csrf_token(checkout, redis_db):
    engine, buyer, order = checkout
    client = APIClient(enforce_csrf_checks=True)
    client.force_login(buyer)
    before = inventory_redis_snapshot(redis_db)

    response = _post_cancel(client, order)
    assert response.status_code == 403
    assert response["Cache-Control"] == "private, no-store"
    assert not OrderReleaseIntent.objects.filter(order=order).exists()
    assert inventory_redis_snapshot(redis_db) == before

    csrf_request = RequestFactory().get("/")
    token = get_token(csrf_request)
    client.cookies["csrftoken"] = csrf_request.META["CSRF_COOKIE"]
    success = _post_cancel(client, order, HTTP_X_CSRFTOKEN=token)
    intent = OrderReleaseIntent.objects.get(order=order)
    assert success.status_code == 200 and success.json()["operation_id"] == str(intent.pk)
    assert success["Cache-Control"] == "private, no-store"
    _assert_cancelled(engine, order, intent)
