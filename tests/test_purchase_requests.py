from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import UTC, datetime
from threading import Barrier, Event as ThreadEvent
from time import monotonic, sleep
from uuid import uuid4

import pytest
from django.contrib.auth import get_user_model
from django.db import DatabaseError, connection, connections
from django.test import override_settings
from redis import Redis
from rest_framework.test import APIClient

from events.models import Event
from inventory import services
from inventory.coordination import InventoryPaused, recovery_lock
from inventory.models import InventoryControl, InventoryRequest, Reservation, TicketType
from inventory.reservation_service import submit_purchase_request
from inventory.tasks import process_inventory_initialization
from waiting_room.services import InvalidCredential, WaitingRoom

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def redis_stores(settings, monkeypatch):
    prefix = f"eventflow:test:purchase:{uuid4().hex}"
    monkeypatch.setattr(services, "PREFIX", prefix)
    monkeypatch.setattr(process_inventory_initialization, "apply_async", lambda *args, **kwargs: None)
    settings.WAITING_ROOM_REDIS_PREFIX = prefix
    settings.WAITING_ROOM_ACTIVE_LEASE_TTL = 120
    caches = settings.CACHES
    settings.CACHES = {
        **caches,
        "default": {**caches["default"], "KEY_PREFIX": prefix},
        "sessions": {**caches["sessions"], "KEY_PREFIX": prefix},
    }
    with ExitStack() as stack:
        stores = [
            stack.enter_context(Redis.from_url(url, decode_responses=True))
            for url in (
                settings.WAITING_ROOM_REDIS_URL, settings.INVENTORY_REDIS_URL,
                caches["default"]["LOCATION"], caches["sessions"]["LOCATION"],
            )
        ]
        for store in stores:
            store.ping()
        try:
            yield stores[0]
        finally:
            for store in stores:
                keys = list(store.scan_iter(match=f"{prefix}:*"))
                if keys:
                    store.unlink(*keys)


def create_event(slug):
    return Event.objects.create(name=slug, slug=slug, is_published=True, waiting_room_enabled=True)


def create_ticket(event, capacity=6):
    ticket = TicketType.objects.create(event=event, name="Standard", price="15.00", capacity=capacity)
    services.Inventory(ticket.pk).initialize(capacity)
    return ticket


@pytest.fixture
def sale(redis_stores):
    event = create_event("sale")
    return event, create_ticket(event), get_user_model().objects.create_user(username="buyer")


def admit(event, buyer):
    room = WaitingRoom(event.pk, buyer.pk)
    admitted = room.join(uuid4().hex)
    assert admitted["status"] == "ADMITTED"
    return room, admitted, room.issue_token(admitted)


def buyer_client(buyer=None, *, csrf=False):
    client = APIClient(enforce_csrf_checks=csrf)
    if buyer is not None:
        client.force_login(buyer)
    return client


def buy(client, event, ticket, key, *, token="", quantity=1, **extra):
    headers = {"Idempotency-Key": str(key)}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return client.post(
        f"/api/v1/events/{event.slug}/purchase-requests/",
        {"ticket_type_id": ticket.pk, "quantity": quantity, **extra}, format="json", headers=headers,
    )


def redis_ms(redis):
    seconds, microseconds = redis.time()
    return seconds * 1000 + microseconds // 1000


@pytest.mark.parametrize(("scenario", "http_status", "code"), [
    ("anonymous", 403, "LOGIN_REQUIRED"),
    ("missing-token", 401, "INVALID_CREDENTIAL"),
    ("bad-signature", 401, "INVALID_CREDENTIAL"),
    ("wrong-user", 401, "INVALID_CREDENTIAL"),
    ("wrong-event", 401, "INVALID_CREDENTIAL"),
    ("expired-token", 401, "INVALID_CREDENTIAL"),
    ("missing-lease", 401, "INVALID_CREDENTIAL"),
    ("unpublished", 404, "TICKET_UNAVAILABLE"),
    ("disabled-room", 404, "TICKET_UNAVAILABLE"),
    ("wrong-ticket-event", 404, "TICKET_UNAVAILABLE"),
    ("inactive-ticket", 404, "TICKET_UNAVAILABLE"),
    ("waiting-room-outage", 503, "WAITING_ROOM_UNAVAILABLE"),
    ("csrf-required", 403, None),
])
def test_admission_rejections_do_not_reach_inventory(sale, redis_stores, monkeypatch, scenario, http_status, code):
    event, ticket, buyer = sale
    room, admitted, token = admit(event, buyer)
    client = buyer_client(buyer, csrf=scenario == "csrf-required")
    context = ExitStack()
    if scenario == "anonymous":
        client = buyer_client()
    elif scenario == "missing-token":
        token = ""
    elif scenario == "bad-signature":
        token = "x" + token
    elif scenario == "wrong-user":
        other = get_user_model().objects.create_user(username="other")
        _, _, token = admit(event, other)
    elif scenario == "wrong-event":
        _, _, token = admit(create_event("other-event"), buyer)
    elif scenario == "expired-token":
        token = room.issue_token({**admitted, "expires_at": redis_ms(redis_stores) - 1})
    elif scenario == "missing-lease":
        room.leave(ticket=admitted["session_id"])
    elif scenario == "unpublished":
        event.is_published = False
        event.save(update_fields=["is_published"])
    elif scenario == "disabled-room":
        event.waiting_room_enabled = False
        event.save(update_fields=["waiting_room_enabled"])
    elif scenario == "wrong-ticket-event":
        ticket = create_ticket(create_event("another-ticket-event"))
    elif scenario == "inactive-ticket":
        ticket.is_active = False
        ticket.save(update_fields=["is_active"])
    elif scenario == "waiting-room-outage":
        context.enter_context(override_settings(WAITING_ROOM_REDIS_URL="redis://127.0.0.1:1/2"))

    def unexpected_reserve(*args, **kwargs):
        pytest.fail("A rejected purchase request reached Redis reserve")

    monkeypatch.setattr(services.Inventory, "reserve", unexpected_reserve)
    with context:
        response = buy(client, event, ticket, uuid4(), token=token)
    assert response.status_code == http_status
    assert response["Cache-Control"] == "private, no-store"
    if code:
        assert response.json() == {"code": code}
    assert InventoryRequest.objects.count() == Reservation.objects.count() == 0
    assert services.Inventory(ticket.pk).available() == 6


@pytest.mark.parametrize(("key", "quantity", "extra"), [
    ("non-uuid", 1, {}),
    (uuid4().hex, 1, {}),
    (str(uuid4()).upper(), 1, {}),
    (str(uuid4()), 0, {}),
    (str(uuid4()), True, {}),
    (str(uuid4()), "2", {}),
    (str(uuid4()), 2**31, {}),
    (str(uuid4()), 1, {"user_id": 99}),
    (str(uuid4()), 1, {"ttl_ms": 9_999_999}),
])
def test_invalid_purchase_inputs_do_not_create_requests(sale, key, quantity, extra):
    event, ticket, buyer = sale
    _, _, token = admit(event, buyer)
    response = buy(buyer_client(buyer), event, ticket, key, token=token, quantity=quantity, **extra)
    assert response.status_code == 400
    assert response.json() == {"code": "INVALID_REQUEST"}
    assert InventoryRequest.objects.count() == Reservation.objects.count() == 0
    assert services.Inventory(ticket.pk).available() == 6


def test_purchase_csrf_and_confirmed_hold(sale, settings):
    event, ticket, buyer = sale
    _, admitted, token = admit(event, buyer)
    client = buyer_client(buyer, csrf=True)
    assert client.get("/accounts/login/").status_code == 200
    csrf = client.cookies[settings.CSRF_COOKIE_NAME].value
    request_id = uuid4()
    response = client.post(
        f"/api/v1/events/{event.slug}/purchase-requests/",
        {"ticket_type_id": ticket.pk, "quantity": 2}, format="json",
        headers={
            "Authorization": f"Bearer {token}", "Idempotency-Key": str(request_id),
            "X-CSRFToken": csrf,
        },
    )
    assert response.status_code == 201
    recorded = InventoryRequest.objects.get(pk=request_id)
    reservation = recorded.reservation
    assert response.json() == {
        "request_id": str(request_id), "status": "HELD", "reservation_id": str(reservation.pk),
        "expires_at": reservation.expires_at.isoformat(), "available": 4,
    }
    assert recorded.admission_session_id == admitted["session_id"]
    assert recorded.admission_expires_at == datetime.fromtimestamp(admitted["expires_at"] / 1000, UTC)
    assert recorded.ttl_ms == 900_000
    assert reservation.user_id == buyer.pk
    assert InventoryRequest.objects.count() == Reservation.objects.count() == 1


def test_insufficient_stock_uses_session_and_replays(sale):
    event, ticket, buyer = sale
    _, _, token = admit(event, buyer)
    request_id = uuid4()
    client = buyer_client(buyer)
    denied = buy(client, event, ticket, request_id, token=token, quantity=7)
    assert denied.status_code == 409
    assert denied.json() == {
        "code": "INSUFFICIENT_STOCK", "status": "INSUFFICIENT_STOCK",
        "request_id": str(request_id), "available": 6,
    }
    assert buy(client, event, ticket, request_id, quantity=7).json() == denied.json()
    assert buy(client, event, ticket, uuid4(), token=token).json() == {"code": "ADMISSION_ALREADY_USED"}
    assert InventoryRequest.objects.get().status == "INSUFFICIENT_STOCK"
    assert not Reservation.objects.exists()
    assert services.Inventory(ticket.pk).available() == 6


def test_replay_is_scoped_and_preserves_original_ttl(sale):
    event, ticket, buyer = sale
    _, _, token = admit(event, buyer)
    request_id = uuid4()
    client = buyer_client(buyer)
    first = buy(client, event, ticket, request_id, token=token, quantity=2)
    assert first.status_code == 201
    assert buy(client, event, ticket, request_id, quantity=1).json() == {"code": "IDEMPOTENCY_CONFLICT"}
    other_ticket = create_ticket(event)
    assert buy(client, event, other_ticket, request_id, quantity=2).json() == {"code": "IDEMPOTENCY_CONFLICT"}
    other = get_user_model().objects.create_user(username="other-buyer")
    assert buy(buyer_client(other), event, ticket, request_id, quantity=2).json() == {
        "code": "IDEMPOTENCY_CONFLICT",
    }
    assert buy(client, create_event("different-event"), ticket, request_id, quantity=2).json() == {
        "code": "IDEMPOTENCY_CONFLICT",
    }
    event.is_published = False
    event.save(update_fields=["is_published"])
    with override_settings(
        INVENTORY_RESERVATION_TTL_SECONDS=2,
        WAITING_ROOM_REDIS_URL="redis://127.0.0.1:1/2",
    ):
        assert buy(client, event, ticket, request_id, quantity=2).json() == first.json()
    assert InventoryRequest.objects.count() == Reservation.objects.count() == 1
    assert services.Inventory(ticket.pk).available() == 4


@pytest.mark.parametrize("same_key", [False, True])
def test_concurrent_purchase_uses_one_admission(sale, same_key):
    event, ticket, buyer = sale
    _, _, token = admit(event, buyer)
    common_key = uuid4()
    barrier = Barrier(8, timeout=10)

    def contender(_):
        try:
            client = buyer_client(buyer)
            barrier.wait()
            result = buy(client, event, ticket, common_key if same_key else uuid4(), token=token)
            return result.status_code, result.json()
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(contender, range(8)))
    held = [body for status, body in results if status == 201]
    denied = [body for status, body in results if status == 409]
    assert len(held) == (8 if same_key else 1)
    assert all(body == held[0] for body in held)
    assert denied == ([{"code": "ADMISSION_ALREADY_USED"}] * (0 if same_key else 7))
    assert InventoryRequest.objects.count() == Reservation.objects.count() == 1
    assert services.Inventory(ticket.pk).available() == 5


def test_admission_verified_before_lease_expiry_allows_one_request(sale, redis_stores, monkeypatch):
    event, ticket, buyer = sale
    room, admitted, token = admit(event, buyer)
    session_id = admitted["session_id"]
    request_ids = [uuid4(), uuid4()]
    real_verify = WaitingRoom.verify_admission

    def expire_lease():
        deadline = redis_ms(redis_stores) - 1
        with redis_stores.pipeline() as pipe:
            pipe.hset(f"{room.root}:session:{session_id}", "expires_at", deadline)
            pipe.zadd(room.keys[2], {session_id: deadline})
            pipe.execute()

    # Both calls must pass the real verifier before Redis marks the lease expired.
    verified = Barrier(len(request_ids), action=expire_lease, timeout=10)

    def verify_then_expire(self, presented_token):
        assert not connection.in_atomic_block
        claim = real_verify(self, presented_token)
        assert claim.expires_at == admitted["expires_at"]
        assert not InventoryRequest.objects.filter(pk__in=request_ids).exists()
        verified.wait()
        return claim

    def contender(request_id):
        try:
            response = buy(buyer_client(buyer), event, ticket, request_id, token=token)
            return response.status_code, response.json()
        finally:
            connections.close_all()

    with monkeypatch.context() as patch:
        patch.setattr(WaitingRoom, "verify_admission", verify_then_expire)
        with ThreadPoolExecutor(max_workers=len(request_ids)) as executor:
            results = list(executor.map(contender, request_ids))

    assert sorted(status for status, _ in results) == [201, 409]
    held = next(body for status, body in results if status == 201)
    assert next(body for status, body in results if status == 409) == {"code": "ADMISSION_ALREADY_USED"}
    record = InventoryRequest.objects.get()
    assert str(record.pk) == held["request_id"]
    assert record.admission_session_id == session_id
    assert record.admission_expires_at == datetime.fromtimestamp(admitted["expires_at"] / 1000, UTC)
    assert str(record.reservation.pk) == held["reservation_id"]

    client = buyer_client(buyer)
    late = buy(client, event, ticket, uuid4(), token=token)
    assert late.status_code == 401
    assert late.json() == {"code": "INVALID_CREDENTIAL"}
    assert buy(client, event, ticket, record.pk).json() == held
    assert InventoryRequest.objects.count() == Reservation.objects.count() == 1
    assert services.Inventory(ticket.pk).available() == 5


@pytest.mark.parametrize("pending", [False, True])
def test_retry_after_token_expires(sale, redis_stores, monkeypatch, pending):
    event, ticket, buyer = sale
    room, admitted, _ = admit(event, buyer)
    deadline = redis_ms(redis_stores) + 2_000
    token = room.issue_token({**admitted, "expires_at": deadline})
    request_id = uuid4()
    client = buyer_client(buyer)
    reserve = services.Inventory.reserve

    def lose_reply(self, *args, **kwargs):
        assert reserve(self, *args, **kwargs)["status"] == "HELD"
        raise services.InventoryUnavailable("Lost reservation reply")

    with monkeypatch.context() as patch:
        if pending:
            patch.setattr(services.Inventory, "reserve", lose_reply)
        initial = buy(client, event, ticket, request_id, token=token, quantity=2)
    assert initial.status_code == (503 if pending else 201)
    if pending:
        assert initial.json() == {"code": "INVENTORY_UNAVAILABLE"}
        assert InventoryRequest.objects.get().status == "PENDING"
        assert not Reservation.objects.exists()
    assert services.Inventory(ticket.pk).available() == 4

    timeout = monotonic() + 8
    while redis_ms(redis_stores) < deadline and monotonic() < timeout:
        sleep(0.02)
    with pytest.raises(InvalidCredential):
        room.verify_admission(token)
    replay = buy(client, event, ticket, request_id, quantity=2)
    assert replay.status_code == 201
    if not pending:
        assert replay.json() == initial.json()
    assert InventoryRequest.objects.count() == Reservation.objects.count() == 1
    assert services.Inventory(ticket.pk).available() == 4


def test_legacy_pending_requires_token_and_records_admission(sale):
    event, ticket, buyer = sale
    _, admitted, token = admit(event, buyer)
    recorded = InventoryRequest.objects.create(
        request_id=uuid4(), ticket_type=ticket, user=buyer, quantity=2, ttl_ms=33000,
    )
    client = buyer_client(buyer)
    assert buy(client, event, ticket, recorded.pk, quantity=2).status_code == 401
    recorded.refresh_from_db()
    assert recorded.admission_session_id is None
    assert services.Inventory(ticket.pk).available() == 6
    assert buy(client, event, ticket, recorded.pk, token=token, quantity=2).status_code == 201
    recorded.refresh_from_db()
    assert recorded.status == "HELD"
    assert recorded.admission_session_id == admitted["session_id"]
    assert recorded.ttl_ms == 33000
    assert buy(client, event, ticket, uuid4(), token=token).json() == {"code": "ADMISSION_ALREADY_USED"}
    assert services.Inventory(ticket.pk).available() == 4


def test_legacy_confirmed_request_cannot_replay_without_recorded_admission(sale):
    event, ticket, buyer = sale
    _, _, token = admit(event, buyer)
    recorded = InventoryRequest.objects.create(
        request_id=uuid4(), ticket_type=ticket, user=buyer, quantity=8, ttl_ms=33000,
        status="INSUFFICIENT_STOCK", result={"status": "INSUFFICIENT_STOCK", "available": 6},
    )
    client = buyer_client(buyer)
    for credential in ("", token):
        response = buy(client, event, ticket, recorded.pk, token=credential, quantity=8)
        assert response.status_code == 401
        assert response.json() == {"code": "INVALID_CREDENTIAL"}
    recorded.refresh_from_db()
    assert recorded.admission_session_id is None
    assert not Reservation.objects.exists()
    assert services.Inventory(ticket.pk).available() == 6


def test_purchase_preserves_pending_when_postgres_result_write_fails(sale, monkeypatch):
    event, ticket, buyer = sale
    _, _, token = admit(event, buyer)
    request_id = uuid4()
    save = InventoryRequest.save
    client = buyer_client(buyer)

    def fail_confirmation(self, *args, **kwargs):
        if self.status == "HELD":
            raise DatabaseError("Simulated confirmation failure")
        return save(self, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(InventoryRequest, "save", fail_confirmation)
        initial = buy(client, event, ticket, request_id, token=token, quantity=2)
    assert initial.status_code == 503
    assert initial.json() == {"code": "INVENTORY_UNAVAILABLE"}
    assert InventoryRequest.objects.get(pk=request_id).status == "PENDING"
    assert not Reservation.objects.exists()
    assert services.Inventory(ticket.pk).available() == 4
    assert buy(client, event, ticket, request_id, quantity=2).status_code == 201
    assert Reservation.objects.count() == 1
    assert services.Inventory(ticket.pk).available() == 4


def test_retry_after_process_interrupt_with_autocommit_during_redis(sale, monkeypatch):
    event, ticket, buyer = sale
    _, _, token = admit(event, buyer)
    request_id = uuid4()
    reserve = services.Inventory.reserve

    def inspect_from_another_connection():
        try:
            status = InventoryRequest.objects.get(pk=request_id).status
            try:
                with recovery_lock():
                    return status, True
            except InventoryPaused:
                return status, False
        finally:
            connections.close_all()

    def interrupt(self, *args, **kwargs):
        assert connection.get_autocommit()
        assert not connection.in_atomic_block
        with ThreadPoolExecutor(max_workers=1) as executor:
            observed = executor.submit(inspect_from_another_connection).result(timeout=5)
        assert observed == ("PENDING", False)
        assert reserve(self, *args, **kwargs)["status"] == "HELD"
        raise SystemExit("Simulated process interruption")

    with monkeypatch.context() as patch:
        patch.setattr(services.Inventory, "reserve", interrupt)
        with pytest.raises(SystemExit):
            submit_purchase_request(
                request_id, event_slug=event.slug, user_id=buyer.pk, ticket_type_id=ticket.pk,
                quantity=2, token=token,
            )
    with ThreadPoolExecutor(max_workers=1) as executor:
        observed = executor.submit(inspect_from_another_connection).result(timeout=5)
    assert observed == ("PENDING", True)
    assert not Reservation.objects.exists()
    assert services.Inventory(ticket.pk).available() == 4
    assert buy(buyer_client(buyer), event, ticket, request_id, quantity=2).status_code == 201
    assert Reservation.objects.count() == 1
    assert services.Inventory(ticket.pk).available() == 4


def test_purchase_paused_returns_retryable_error_without_creating_request(sale):
    event, ticket, buyer = sale
    _, _, token = admit(event, buyer)
    InventoryControl.objects.create(writes_paused=True)
    response = buy(buyer_client(buyer), event, ticket, uuid4(), token=token)
    assert response.status_code == 503
    assert response.json() == {"code": "INVENTORY_PAUSED"}
    assert InventoryRequest.objects.count() == Reservation.objects.count() == 0
    assert services.Inventory(ticket.pk).available() == 6


def test_purchase_rejects_while_recovery_holds_exclusive_lock(sale):
    event, ticket, buyer = sale
    _, _, token = admit(event, buyer)
    locked = ThreadEvent()
    finished = ThreadEvent()

    def keep_recovery_lock():
        try:
            with recovery_lock():
                locked.set()
                assert finished.wait(8)
        finally:
            connections.close_all()

    client = buyer_client(buyer)
    with ThreadPoolExecutor(max_workers=1) as executor:
        recovery = executor.submit(keep_recovery_lock)
        try:
            assert locked.wait(5)
            response = buy(client, event, ticket, uuid4(), token=token)
        finally:
            finished.set()
        recovery.result(timeout=5)
    assert response.status_code == 503
    assert response.json() == {"code": "INVENTORY_PAUSED"}
    assert InventoryRequest.objects.count() == Reservation.objects.count() == 0
    assert services.Inventory(ticket.pk).available() == 6
