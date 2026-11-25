import json
import socket
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event as ThreadEvent, local
from time import monotonic, sleep
from uuid import uuid4

import pytest
from django.contrib import admin
from django.contrib.auth import get_user_model
from django.core import signing
from django.core.cache import cache
from django.db import connection, connections
from django.test.utils import CaptureQueriesContext
from redis import Redis
from rest_framework.test import APIClient

from events import metadata
from events.metadata import event_cache_key
from events.models import Event
from waiting_room import services

pytestmark = pytest.mark.django_db


@pytest.fixture(autouse=True)
def isolated_event_cache(settings):
    prefix = f"eventflow:test:event:{uuid4().hex}"
    config = settings.CACHES["default"]
    settings.CACHES = {**settings.CACHES, "default": {**config, "KEY_PREFIX": prefix}}
    yield
    with Redis.from_url(config["LOCATION"], decode_responses=True) as conn:
        owned = list(conn.scan_iter(match=f"{prefix}:*"))
        if owned:
            conn.unlink(*owned)


@pytest.fixture
def redis_db(settings):
    prefix = f"eventflow:test:wr:{uuid4().hex}"
    settings.WAITING_ROOM_REDIS_PREFIX = prefix
    settings.WAITING_ROOM_BUCKET_CAPACITY = 10
    settings.WAITING_ROOM_ADMISSION_RATE = 0.001
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 100
    settings.WAITING_ROOM_WAITING_IDLE_TTL = 20
    settings.WAITING_ROOM_ACTIVE_LEASE_TTL = 20
    settings.WAITING_ROOM_DISPATCH_BATCH_LIMIT = 100
    settings.WAITING_ROOM_REPLAY_TTL = 30
    settings.WAITING_ROOM_MAX_WAITING_SESSIONS = 100
    with Redis.from_url(settings.WAITING_ROOM_REDIS_URL, decode_responses=True) as conn:
        conn.ping()
        try:
            yield conn
        finally:
            owned = list(conn.scan_iter(match=f"{prefix}:*"))
            if owned:
                conn.unlink(*owned)


@pytest.fixture
def event():
    return Event.objects.create(
        name="Sample event", slug="sample", is_published=True, waiting_room_enabled=True,
    )


@pytest.fixture(autouse=True)
def isolated_session_cache(settings):
    prefix = f"eventflow:test:wr-auth:{uuid4().hex}"
    original = settings.CACHES["sessions"]
    settings.CACHES = {
        **settings.CACHES,
        "sessions": {**original, "KEY_PREFIX": prefix},
    }
    yield
    with Redis.from_url(original["LOCATION"]) as conn:
        owned = list(conn.scan_iter(match=f"{prefix}:*"))
        if owned:
            conn.unlink(*owned)


@pytest.fixture
def buyer():
    return get_user_model().objects.create_user(username="buyer")


@pytest.fixture
def device(buyer):
    def login(user=buyer, *, enforce_csrf_checks=False):
        client = APIClient(enforce_csrf_checks=enforce_csrf_checks)
        client.force_login(user)
        return client

    return login


@pytest.fixture
def room(redis_db, event, buyer):
    return services.WaitingRoom(event.pk, buyer.pk)


def api_path(event, operation):
    return f"/api/v1/events/{event.slug}/waiting-room/{operation}/"


def join_api(client, event, key=None):
    return client.post(api_path(event, "join"), headers={"Idempotency-Key": key or uuid4().hex})


def status_api(client, event, ticket):
    return client.get(api_path(event, "status"), headers={"X-Queue-Ticket": ticket})


def heartbeat_api(client, event, ticket):
    return client.post(api_path(event, "heartbeat"), headers={"X-Queue-Ticket": ticket})


def redis_ms(conn):
    seconds, micros = conn.time()
    return seconds * 1000 + micros // 1000


def session_key(room, ticket):
    return f"{room.root}:session:{ticket}"


def eventually(check, timeout=3):
    end = monotonic() + timeout
    while monotonic() < end:
        result = check()
        if result:
            return result
        sleep(0.04)
    pytest.fail("Redis deadline/refill condition did not become true")


def test_all_waiting_room_routes_require_session_login(redis_db, event):
    anonymous = APIClient()
    ticket = "x" * 43
    for response in (
        join_api(anonymous, event),
        status_api(anonymous, event, ticket),
        heartbeat_api(anonymous, event, ticket),
        anonymous.post(api_path(event, "leave"), headers={"X-Queue-Ticket": ticket}),
    ):
        assert response.status_code == 403
        assert response.json() == {"code": "LOGIN_REQUIRED"}
        assert response.headers["Cache-Control"] == "private, no-store"


def test_authenticated_devices_resume_the_same_waiting_and_admitted_session(redis_db, event, buyer, device, settings):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    blocker = get_user_model().objects.create_user(username="blocker")
    stopper = services.WaitingRoom(event.pk, blocker.pk)
    occupied = stopper.join(uuid4().hex)
    first_device, second_device = device(), device()
    assert first_device.cookies[settings.SESSION_COOKIE_NAME] != second_device.cookies[settings.SESSION_COOKIE_NAME]

    first = join_api(first_device, event).json()
    second = join_api(second_device, event).json()
    assert first["status"] == second["status"] == "WAITING"
    assert first["position"] == second["position"] == 1
    assert first["queue_ticket"] == second["queue_ticket"]

    room = services.WaitingRoom(event.pk, buyer.pk)
    assert redis_db.zrange(room.keys[0], 0, -1) == [first["queue_ticket"]]
    assert redis_db.get(f"{room.root}:user:{buyer.pk}") == first["queue_ticket"]
    stopper.leave(ticket=occupied["session_id"])
    admitted = join_api(second_device, event).json()
    assert admitted["status"] == "ADMITTED"
    assert admitted["queue_ticket"] == first["queue_ticket"]
    assert room.verify_admission(admitted["admission_token"]).session_id == first["queue_ticket"]
    assert redis_db.get(room.keys[3]) == "2"


def test_same_idempotency_key_for_different_users_does_not_share_credentials(redis_db, event, buyer, device):
    other = get_user_model().objects.create_user(username="other-buyer")
    owner_device, other_device = device(), device(other)
    shared = uuid4().hex
    response = owner_device.post(
        api_path(event, "join"), {"user_id": other.pk}, format="json",
        headers={"Idempotency-Key": shared},
    )
    assert response.status_code == 200
    owned = response.json()
    foreign = join_api(other_device, event, shared).json()
    assert owned["queue_ticket"] != foreign["queue_ticket"]
    room = services.WaitingRoom(event.pk, buyer.pk)
    assert redis_db.hget(session_key(room, owned["queue_ticket"]), "user_id") == str(buyer.pk)

    ticket_headers = {"X-Queue-Ticket": owned["queue_ticket"]}
    token_headers = {"Authorization": f"Bearer {owned['admission_token']}"}
    for response in (
        status_api(other_device, event, owned["queue_ticket"]),
        heartbeat_api(other_device, event, owned["queue_ticket"]),
        other_device.post(api_path(event, "heartbeat"), headers=token_headers),
        other_device.post(api_path(event, "leave"), headers=ticket_headers),
        other_device.post(api_path(event, "leave"), headers=token_headers),
    ):
        assert response.status_code == 401
        assert response.json() == {"code": "INVALID_CREDENTIAL"}
    assert status_api(owner_device, event, owned["queue_ticket"]).json()["status"] == "ADMITTED"
    with pytest.raises(services.InvalidCredential):
        services.WaitingRoom(event.pk, other.pk).verify_admission(owned["admission_token"])


def test_replayed_leave_and_stale_expiry_preserve_new_mapping(redis_db, room):
    first = room.join(uuid4().hex)
    old_ticket = first["session_id"]
    mapping = f"{room.root}:user:{room.user_id}"
    assert room.leave(ticket=old_ticket)["status"] == "LEFT"
    assert redis_db.get(mapping) is None
    second = room.join(uuid4().hex)
    new_ticket = second["session_id"]
    assert new_ticket != old_ticket
    assert room.leave(ticket=old_ticket)["status"] == "LEFT"
    assert redis_db.get(mapping) == new_ticket

    # Simulate a delayed index entry for an older session reaching the pruning pass.
    redis_db.zadd(room.keys[2], {old_ticket: redis_ms(redis_db) - 1})
    assert room.join(uuid4().hex)["session_id"] == new_ticket
    assert redis_db.get(mapping) == new_ticket
    assert room.status(old_ticket)["status"] == "EXPIRED"


def test_legacy_anonymous_ticket_and_signed_token_are_unusable(redis_db, event, buyer, device, room):
    old_ticket = "x" * 43
    old_lease = "y" * 43
    deadline = redis_ms(redis_db) + 60_000
    legacy = room.root.replace(":v3:", ":v2:")
    redis_db.hset(f"{legacy}:session:{old_ticket}", mapping={
        "state": "ADMITTED", "lease": old_lease, "expires_at": deadline,
    })
    redis_db.zadd(f"{legacy}:active", {old_ticket: deadline})
    token = signing.dumps({
        "event_id": event.pk, "session_id": old_ticket, "lease_id": old_lease, "expires_at": deadline,
    }, salt="eventflow.waiting-room.admission.v2")

    client = device()
    assert status_api(client, event, old_ticket).json() == {"status": "EXPIRED"}
    response = client.post(api_path(event, "heartbeat"), headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 401
    assert join_api(client, event).json()["queue_ticket"] != old_ticket


def test_session_bootstrap_supplies_csrf_and_relogin_keeps_ticket(redis_db, settings, event, buyer, device):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    blocker = get_user_model().objects.create_user(username="blocker")
    services.WaitingRoom(event.pk, blocker.pk).join(uuid4().hex)
    client = device(enforce_csrf_checks=True)
    url = api_path(event, "join")
    key = uuid4().hex
    assert client.post(url, headers={"Idempotency-Key": key}).status_code == 403

    bootstrap = client.get("/accounts/session/")
    assert bootstrap.json()["user_id"] == buyer.pk
    assert "no-store" in bootstrap.headers["Cache-Control"]
    csrf = bootstrap.json()["csrf_token"]
    response = client.post(url, headers={"Idempotency-Key": key, "X-CSRFToken": csrf})
    assert response.status_code == 200
    ticket = response.json()["queue_ticket"]
    assert client.post("/accounts/logout/", {"csrfmiddlewaretoken": csrf}).status_code == 302
    assert status_api(client, event, ticket).json() == {"code": "LOGIN_REQUIRED"}

    returning = device(enforce_csrf_checks=True)
    new_csrf = returning.get("/accounts/session/").json()["csrf_token"]
    recovered = returning.post(
        api_path(event, "heartbeat"), headers={"X-Queue-Ticket": ticket, "X-CSRFToken": new_csrf},
    )
    assert recovered.json()["status"] == "WAITING"
    assert recovered.json()["position"] == 1


def test_event_join_gating_and_private_cache_headers(redis_db, event, buyer, device, django_capture_on_commit_callbacks):
    client = device()
    assert admin.site.is_registered(Event)
    missing_key = client.post(api_path(event, "join"))
    assert missing_key.status_code == 400
    event.is_published = False
    with django_capture_on_commit_callbacks(execute=True):
        event.save()
    unpublished = join_api(client, event)
    assert unpublished.status_code == 404
    event.is_published = True
    event.waiting_room_enabled = False
    with django_capture_on_commit_callbacks(execute=True):
        event.save()
    disabled = join_api(client, event)
    assert disabled.status_code == 404
    event.waiting_room_enabled = True
    with django_capture_on_commit_callbacks(execute=True):
        event.save()

    key = uuid4().hex
    joined = join_api(client, event, key)
    replay = join_api(client, event, key)
    ticket = joined.json()["queue_ticket"]
    checked = status_api(client, event, ticket)
    assert joined.status_code == replay.status_code == checked.status_code == 200
    assert joined.json()["status"] == "ADMITTED"
    assert replay.json()["queue_ticket"] == ticket
    assert checked.json()["expires_at"] == joined.json()["expires_at"]
    assert services.WaitingRoom(event.pk, buyer.pk).verify_admission(checked.json()["admission_token"]).session_id == ticket
    for response in (missing_key, unpublished, disabled, joined, replay, checked):
        assert response.headers["Cache-Control"] == "private, no-store"


def test_fifo_position_and_leave_reentry(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    room, first_room, second_room, third_room = (
        services.WaitingRoom(event.pk, owner) for owner in range(1, 5)
    )
    blocker = room.join(uuid4().hex)
    key = uuid4().hex
    first = first_room.join(key)
    second = second_room.join(uuid4().hex)
    third = third_room.join(uuid4().hex)
    assert blocker["status"] == "ADMITTED"
    waiting = [first, second, third]
    assert [row["position"] for row in waiting] == [1, 2, 3]
    assert redis_db.zrange(room.keys[0], 0, -1, withscores=True) == [
        (row["session_id"], float(sequence)) for sequence, row in enumerate(waiting, start=2)
    ]
    assert first_room.join(key)["session_id"] == first["session_id"]

    token = room.issue_token(blocker)
    left = room.leave(token=token)
    assert left["status"] == "LEFT"
    assert left["admitted_users"] == 1
    assert redis_db.zrange(room.keys[2], 0, -1) == [first["session_id"]]
    assert room.leave(token=token)["status"] == "LEFT"
    assert third_room.status(third["session_id"])["position"] == 2
    assert first_room.status(first["session_id"])["status"] == "ADMITTED"
    assert second_room.leave(ticket=second["session_id"])["status"] == "LEFT"
    assert second_room.leave(ticket=second["session_id"])["status"] == "LEFT"
    assert third_room.status(third["session_id"])["position"] == 1
    rejoined = second_room.join(uuid4().hex)
    assert rejoined["position"] == 2
    assert rejoined["session_id"] != second["session_id"]


def test_events_have_independent_queues_and_buckets(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_BUCKET_CAPACITY = 1
    other = Event.objects.create(
        name="Other event", slug="other", is_published=True, waiting_room_enabled=True,
    )
    first_room, second_room = services.WaitingRoom(event.pk, 1), services.WaitingRoom(other.pk, 1)
    key = uuid4().hex
    first = first_room.join(key)
    second = second_room.join(key)
    assert first["status"] == second["status"] == "ADMITTED"
    assert first["session_id"] != second["session_id"]
    assert services.WaitingRoom(event.pk, 2).join(uuid4().hex)["position"] == 1
    assert services.WaitingRoom(other.pk, 2).join(uuid4().hex)["position"] == 1


def test_token_bucket_initial_capacity(redis_db, settings, event):
    settings.WAITING_ROOM_BUCKET_CAPACITY = 2
    states = [
        services.WaitingRoom(event.pk, owner).join(uuid4().hex)["status"]
        for owner in range(1, 5)
    ]
    assert states == [
        "ADMITTED", "ADMITTED", "WAITING", "WAITING",
    ]


def test_token_bucket_refills_using_real_redis_time(redis_db, settings, event):
    settings.WAITING_ROOM_BUCKET_CAPACITY = 1
    settings.WAITING_ROOM_ADMISSION_RATE = 2
    assert services.WaitingRoom(event.pk, 1).join(uuid4().hex)["status"] == "ADMITTED"
    room = services.WaitingRoom(event.pk, 2)
    queued = room.join(uuid4().hex)
    assert queued["status"] == "WAITING"
    eventually(lambda: room.waiting_heartbeat(queued["session_id"])["status"] == "ADMITTED")


def parallel_calls(monkeypatch, redis_url, arguments, call):
    barrier = Barrier(len(arguments), timeout=10)
    worker = local()

    def run(argument):
        with Redis.from_url(redis_url, single_connection_client=True, decode_responses=True) as conn:
            worker.script = conn.register_script(services.SCRIPT)
            client_id = conn.client_id()
            barrier.wait()
            return client_id, call(argument)

    with monkeypatch.context() as patch:
        patch.setattr(services, "redis_script", lambda *_: worker.script)
        with ThreadPoolExecutor(max_workers=len(arguments)) as executor:
            rows = list(executor.map(run, arguments))
    assert len({client for client, _ in rows}) == len(arguments)
    return [row for _, row in rows]


def test_concurrent_join_with_separate_connections(redis_db, settings, event, monkeypatch):
    settings.WAITING_ROOM_BUCKET_CAPACITY = 4
    room = services.WaitingRoom(event.pk, 1)
    requests = [(owner, uuid4().hex) for owner in range(1, 13)]
    # The same owner races other devices with different idempotency keys.
    requests += [(12, uuid4().hex) for _ in range(6)]
    results = parallel_calls(
        monkeypatch, settings.WAITING_ROOM_REDIS_URL, requests,
        lambda request: services.WaitingRoom(event.pk, request[0]).join(request[1]),
    )
    by_owner = defaultdict(set)
    for (owner, _), row in zip(requests, results, strict=True):
        by_owner[owner].add(row["session_id"])
    assert all(len(ids) == 1 for ids in by_owner.values())
    assert len(set.union(*by_owner.values())) == len(by_owner) == 12
    assert int(redis_db.get(room.keys[3])) == 12
    assert redis_db.zcard(room.keys[2]) == 4
    scores = [score for _, score in redis_db.zrange(room.keys[0], 0, -1, withscores=True)]
    assert scores == list(range(5, 13))


def test_concurrent_dispatch_preserves_fifo_and_active_limit(redis_db, settings, event, monkeypatch):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 3
    room = services.WaitingRoom(event.pk, 1)
    blockers = [
        services.WaitingRoom(event.pk, owner).join(uuid4().hex)["session_id"]
        for owner in range(1, 4)
    ]
    waiting = [
        (owner, services.WaitingRoom(event.pk, owner).join(uuid4().hex)["session_id"])
        for owner in range(4, 12)
    ]
    tickets = [ticket for _, ticket in waiting]
    assert redis_db.zrange(room.keys[0], 0, -1) == tickets
    expired = redis_ms(redis_db) - 1
    redis_db.zadd(room.keys[2], dict.fromkeys(blockers, expired))
    parallel_calls(
        monkeypatch, settings.WAITING_ROOM_REDIS_URL, waiting[::-1],
        lambda request: services.WaitingRoom(event.pk, request[0]).waiting_heartbeat(request[1]),
    )
    assert set(redis_db.zrange(room.keys[2], 0, -1)) == set(tickets[:3])
    assert redis_db.zrange(room.keys[0], 0, -1) == tickets[3:]


def test_expired_active_lease_releases_slot(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_ACTIVE_LEASE_TTL = 1
    room = services.WaitingRoom(event.pk, 1)
    waiting_room = services.WaitingRoom(event.pk, 2)
    admitted = room.join(uuid4().hex)
    waiting = waiting_room.join(uuid4().hex)
    assert waiting["status"] == "WAITING"
    eventually(lambda: waiting_room.waiting_heartbeat(waiting["session_id"])["status"] == "ADMITTED")
    assert room.status(admitted["session_id"])["status"] == "EXPIRED"
    with pytest.raises(services.InvalidCredential):
        room.verify_admission(room.issue_token(admitted))


def test_initial_active_lease_is_capped_at_admission(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_DURATION = 5
    settings.WAITING_ROOM_ACTIVE_LEASE_TTL = 20
    room = services.WaitingRoom(event.pk, 1)
    before = redis_ms(redis_db)
    admitted = room.join(uuid4().hex)
    after = redis_ms(redis_db)
    ticket = admitted["session_id"]
    maximum = int(redis_db.hget(session_key(room, ticket), "max_active_until"))
    assert before + 5_000 <= maximum <= after + 5_000
    assert admitted["expires_at"] == maximum
    assert redis_db.zscore(room.keys[2], ticket) == maximum
    assert room.verify_admission(room.issue_token(admitted)).expires_at == maximum


def test_active_heartbeat_extends_idle_lease_but_never_changes_maximum(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_DURATION = 15
    settings.WAITING_ROOM_ACTIVE_LEASE_TTL = 5
    room = services.WaitingRoom(event.pk, 1)
    admitted = room.join(uuid4().hex)
    ticket = admitted["session_id"]
    key = session_key(room, ticket)
    maximum = int(redis_db.hget(key, "max_active_until"))

    settings.WAITING_ROOM_ACTIVE_LEASE_TTL = 10
    room = services.WaitingRoom(event.pk, 1)
    extended = room.heartbeat(room.issue_token(admitted))
    assert admitted["expires_at"] < extended["expires_at"] < maximum
    assert redis_db.zscore(room.keys[2], ticket) == extended["expires_at"]
    assert int(redis_db.hget(key, "max_active_until")) == maximum

    settings.WAITING_ROOM_MAX_ACTIVE_DURATION = 1
    settings.WAITING_ROOM_ACTIVE_LEASE_TTL = 60
    room = services.WaitingRoom(event.pk, 1)
    assert room.heartbeat(room.issue_token(admitted))["expires_at"] == extended["expires_at"]
    for _ in range(3):
        extended = room.heartbeat(room.issue_token(extended))
        assert extended["expires_at"] == maximum
        assert redis_db.zscore(room.keys[2], ticket) == maximum
        assert int(redis_db.hget(key, "max_active_until")) == maximum


def test_absolute_active_expiry_cleans_slot_and_allows_fresh_join(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_DURATION = 2
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    owner = services.WaitingRoom(event.pk, 1)
    next_buyer = services.WaitingRoom(event.pk, 2)
    first_key = uuid4().hex
    admitted = owner.join(first_key)
    ticket = admitted["session_id"]
    token = owner.issue_token(admitted)
    queued = next_buyer.join(uuid4().hex)
    assert queued["status"] == "WAITING"
    assert redis_db.hget(session_key(next_buyer, queued["session_id"]), "max_active_until") is None

    eventually(lambda: redis_ms(redis_db) >= admitted["expires_at"])
    with pytest.raises(services.InvalidCredential):
        owner.verify_admission(token)
    assert redis_db.zscore(owner.keys[2], ticket) == admitted["expires_at"]
    assert owner.status(ticket)["status"] == "EXPIRED"
    with pytest.raises(services.InvalidCredential):
        owner.heartbeat(token)
    assert redis_db.zscore(owner.keys[2], ticket) is None
    assert redis_db.get(f"{owner.root}:user:1") is None
    assert redis_db.hget(session_key(owner, ticket), "state") == "EXPIRED"

    granted = next_buyer.waiting_heartbeat(queued["session_id"])
    assert granted["status"] == "ADMITTED"
    maximum = redis_db.hget(session_key(next_buyer, queued["session_id"]), "max_active_until")
    assert int(maximum) == granted["expires_at"]
    assert owner.join(first_key)["status"] == "EXPIRED"
    rejoined = owner.join(uuid4().hex)
    assert rejoined["status"] == "WAITING"
    assert rejoined["session_id"] != ticket
    with pytest.raises(services.InvalidCredential):
        owner.heartbeat(token)
    assert redis_db.get(f"{owner.root}:user:1") == rejoined["session_id"]


def test_late_active_heartbeats_and_pruning_are_atomic(redis_db, settings, event, monkeypatch):
    settings.WAITING_ROOM_MAX_ACTIVE_DURATION = 2
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 2
    owner = services.WaitingRoom(event.pk, 1)
    admitted = owner.join(uuid4().hex)
    token = owner.issue_token(admitted)
    settings.WAITING_ROOM_MAX_ACTIVE_DURATION = 60
    other = services.WaitingRoom(event.pk, 2)
    other_admitted = other.join(uuid4().hex)
    next_buyer = services.WaitingRoom(event.pk, 3)
    queued = next_buyer.join(uuid4().hex)
    assert queued["status"] == "WAITING"

    def race(operation):
        if operation == "prune":
            return next_buyer.waiting_heartbeat(queued["session_id"])["status"]
        with pytest.raises(services.InvalidCredential):
            owner.heartbeat(token)
        return "INVALID"

    eventually(lambda: redis_ms(redis_db) >= admitted["expires_at"])
    assert parallel_calls(
        monkeypatch, settings.WAITING_ROOM_REDIS_URL, ["heartbeat", "prune", "heartbeat"], race,
    ) == ["INVALID", "ADMITTED", "INVALID"]
    assert redis_db.hget(session_key(owner, admitted["session_id"]), "state") == "EXPIRED"
    assert redis_db.get(f"{owner.root}:user:1") is None
    assert set(redis_db.zrange(owner.keys[2], 0, -1)) == {
        other_admitted["session_id"], queued["session_id"],
    }
    assert other.verify_admission(other.issue_token(other_admitted)).expires_at == other_admitted["expires_at"]


def test_legacy_v3_active_lease_keeps_its_existing_deadline(redis_db, settings, event):
    room = services.WaitingRoom(event.pk, 1)
    admitted = room.join(uuid4().hex)
    ticket = admitted["session_id"]
    key = session_key(room, ticket)
    # Pre-upgrade v3 records have no maximum or original admission timestamp.
    redis_db.hdel(key, "max_active_until")

    settings.WAITING_ROOM_ACTIVE_LEASE_TTL = 60
    room = services.WaitingRoom(event.pk, 1)
    token = room.issue_token(admitted)
    assert room.verify_admission(token).expires_at == admitted["expires_at"]
    assert room.heartbeat(token)["expires_at"] == admitted["expires_at"]
    assert redis_db.zscore(room.keys[2], ticket) == admitted["expires_at"]
    assert redis_db.hget(key, "max_active_until") is None


def test_bounded_pruning_does_not_block_expired_head(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_WAITING_IDLE_TTL = 1
    settings.WAITING_ROOM_DISPATCH_BATCH_LIMIT = 1
    blocker_room = services.WaitingRoom(event.pk, 1)
    blocker = blocker_room.join(uuid4().hex)
    dead_rooms = [services.WaitingRoom(event.pk, owner) for owner in range(2, 6)]
    expired = [room.join(uuid4().hex) for room in dead_rooms]
    settings.WAITING_ROOM_WAITING_IDLE_TTL = 10
    room = services.WaitingRoom(event.pk, 6)
    survivor = room.join(uuid4().hex)
    assert survivor["position"] == 5

    def past_deadline():
        seconds, micros = redis_db.time()
        return seconds * 1000 + micros // 1000 >= expired[-1]["expires_at"]

    eventually(past_deadline)
    blocker_room.leave(ticket=blocker["session_id"])
    assert room.status(survivor["session_id"])["status"] == "BUSY"
    eventually(lambda: room.waiting_heartbeat(survivor["session_id"])["status"] == "ADMITTED")
    for owner_room, row in zip(dead_rooms, expired, strict=True):
        assert owner_room.status(row["session_id"])["status"] == "EXPIRED"


def test_heartbeat_issues_fresh_claim_and_honors_original_expiry(redis_db, settings, event, buyer, device):
    client = device()
    settings.WAITING_ROOM_ACTIVE_LEASE_TTL = 1
    old = join_api(client, event).json()
    settings.WAITING_ROOM_ACTIVE_LEASE_TTL = 10
    refreshed = client.post(api_path(event, "heartbeat"), headers={
        "Authorization": f"Bearer {old['admission_token']}",
    })
    assert refreshed.status_code == 200
    assert refreshed.headers["Cache-Control"] == "private, no-store"
    new = refreshed.json()
    replay = client.post(api_path(event, "heartbeat"), headers={
        "Authorization": f"Bearer {old['admission_token']}",
    })
    assert replay.json()["expires_at"] == new["expires_at"]
    assert new["expires_at"] > old["expires_at"]
    room = services.WaitingRoom(event.pk, buyer.pk)
    initial = services.decode_admission(event.pk, buyer.pk, old["admission_token"])

    def original_claim_expired():
        seconds, micros = redis_db.time()
        return seconds * 1000 + micros // 1000 >= initial.expires_at

    eventually(original_claim_expired)
    with pytest.raises(services.InvalidCredential):
        room.verify_admission(old["admission_token"])
    assert room.verify_admission(new["admission_token"]).session_id == old["queue_ticket"]


def test_admission_requires_valid_signature_event_and_live_redis_lease(room, redis_db, event):
    joined = room.join(uuid4().hex)
    token = room.issue_token(joined)
    assert room.verify_admission(token).session_id == joined["session_id"]
    bad_claim = ("a" if token[0] != "a" else "b") + token[1:]
    wrong_lease = signing.dumps({
        "event_id": event.pk, "user_id": room.user_id, "session_id": joined["session_id"], "lease_id": "x" * 43,
        "expires_at": joined["expires_at"],
    }, salt=services.TOKEN_SALT)
    for invalid in (bad_claim, wrong_lease):
        with pytest.raises(services.InvalidCredential):
            room.verify_admission(invalid)
    with pytest.raises(services.InvalidCredential):
        services.WaitingRoom(event.pk + 1, room.user_id).verify_admission(token)
    redis_db.zrem(room.keys[2], joined["session_id"])
    with pytest.raises(services.InvalidCredential):
        room.verify_admission(token)


def test_redis_unavailable_fails_closed(room, settings, event, device):
    client = device()
    joined = room.join(uuid4().hex)
    ticket = joined["session_id"]
    token = room.issue_token(joined)
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
        settings.WAITING_ROOM_REDIS_URL = f"redis://127.0.0.1:{port}/2"
        for response in (
            join_api(client, event),
            status_api(client, event, ticket),
            heartbeat_api(client, event, ticket),
            client.post(api_path(event, "heartbeat"), headers={"Authorization": f"Bearer {token}"}),
            client.post(api_path(event, "leave"), headers={"X-Queue-Ticket": ticket}),
            client.post(api_path(event, "leave"), headers={"Authorization": f"Bearer {token}"}),
        ):
            assert response.status_code == 503
            assert response.json()["code"] == "WAITING_ROOM_UNAVAILABLE"
            assert response.headers["Cache-Control"] == "private, no-store"
        with pytest.raises(services.WaitingRoomUnavailable):
            room.verify_admission(token)


def test_queue_full_rejects_new_join_but_allows_replay(redis_db, settings, event, device):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_MAX_WAITING_SESSIONS = 1
    blocker = get_user_model().objects.create_user(username="blocker")
    assert join_api(device(blocker), event).json()["status"] == "ADMITTED"
    client = device()
    newcomer = device(get_user_model().objects.create_user(username="newcomer"))
    key = uuid4().hex
    waiting = join_api(client, event, key).json()
    assert waiting["status"] == "WAITING"
    assert join_api(client, event, key).json()["queue_ticket"] == waiting["queue_ticket"]
    response = join_api(newcomer, event)
    assert response.status_code == 429
    assert response.json()["code"] == "QUEUE_FULL"
    assert int(response.headers["Retry-After"]) > 0
    assert response.headers["Cache-Control"] == "private, no-store"


def test_waiting_heartbeat_preserves_fifo_and_renews_after_original_90_seconds(
    redis_db, settings, event, buyer, device,
):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_WAITING_IDLE_TTL = 90
    room = services.WaitingRoom(event.pk, buyer.pk)
    blocker = get_user_model().objects.create_user(username="blocker")
    services.WaitingRoom(event.pk, blocker.pk).join(uuid4().hex)  # Occupy the only active slot.
    client = device()
    second_device = device(get_user_model().objects.create_user(username="another-buyer"))
    first = join_api(client, event).json()
    second = join_api(second_device, event).json()
    ticket = first["queue_ticket"]
    key = session_key(room, ticket)
    scores = redis_db.zrange(room.keys[0], 0, -1, withscores=True)
    original = redis_db.hgetall(key)
    assert int(original["max_wait_until"]) - int(original["expires_at"]) == (86400 - 90) * 1000

    # Represent an arrival 120s ago whose last heartbeat was 60s ago, using Redis wall time.
    maximum = int(original["max_wait_until"]) - 120_000
    old_deadline = int(original["expires_at"]) - 60_000
    redis_db.hset(key, mapping={"max_wait_until": maximum, "expires_at": old_deadline})
    redis_db.zadd(room.keys[1], {ticket: old_deadline})
    result = heartbeat_api(client, event, ticket)
    assert result.status_code == 200
    assert result.json()["status"] == "WAITING"
    assert result.json()["position"] == 1
    assert status_api(second_device, event, second["queue_ticket"]).json()["position"] == 2
    assert int(redis_db.hget(key, "expires_at")) > old_deadline
    assert int(redis_db.hget(key, "max_wait_until")) == maximum
    assert redis_db.zrange(room.keys[0], 0, -1, withscores=True) == scores


def test_idle_expiry_cannot_restore_position_or_duplicate_idempotent_join(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_WAITING_IDLE_TTL = 1
    settings.WAITING_ROOM_MAX_WAITING_SESSIONS = 1
    services.WaitingRoom(event.pk, 1).join(uuid4().hex)
    room = services.WaitingRoom(event.pk, 2)
    key = uuid4().hex
    waiting = room.join(key)
    ticket = waiting["session_id"]
    eventually(lambda: redis_ms(redis_db) >= waiting["expires_at"])
    assert room.waiting_heartbeat(ticket)["status"] == "EXPIRED"
    replay = room.join(key)
    assert replay["status"] == "EXPIRED"
    assert replay["session_id"] == ticket
    rejoined = room.join(uuid4().hex)
    assert rejoined["position"] == 1
    assert rejoined["session_id"] != ticket
    assert redis_db.zscore(room.keys[0], rejoined["session_id"]) == 3


def test_waiting_heartbeat_never_extends_absolute_deadline(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_WAITING_IDLE_TTL = 5
    settings.WAITING_ROOM_MAX_WAITING_DURATION = 1
    services.WaitingRoom(event.pk, 1).join(uuid4().hex)
    room = services.WaitingRoom(event.pk, 2)
    waiting = room.join(uuid4().hex)
    ticket = waiting["session_id"]
    maximum = int(redis_db.hget(session_key(room, ticket), "max_wait_until"))
    assert room.waiting_heartbeat(ticket)["expires_at"] == maximum
    eventually(lambda: redis_ms(redis_db) >= maximum)
    assert room.waiting_heartbeat(ticket)["status"] == "EXPIRED"


def test_status_fills_event_cache_without_writing_room_state(redis_db, settings, event, buyer, device):
    settings.WAITING_ROOM_BUCKET_CAPACITY = 1
    settings.WAITING_ROOM_ADMISSION_RATE = 2
    blocker = get_user_model().objects.create_user(username="blocker")
    head_user = get_user_model().objects.create_user(username="head-buyer")
    services.WaitingRoom(event.pk, blocker.pk).join(uuid4().hex)
    head = services.WaitingRoom(event.pk, head_user.pk).join(uuid4().hex)["session_id"]
    room = services.WaitingRoom(event.pk, buyer.pk)
    tail = room.join(uuid4().hex)["session_id"]
    head_device, tail_device = device(head_user), device()
    # A refill would admit someone, and there is an overdue entry to prune.
    redis_db.hset(room.keys[4], mapping={"tokens": "0", "updated_at": redis_ms(redis_db) - 1000})
    redis_db.zadd(room.keys[1], {head: redis_ms(redis_db) - 1})

    def snapshot():
        with Redis.from_url(settings.WAITING_ROOM_REDIS_URL) as conn:
            return {
                key: (conn.dump(key), conn.pexpiretime(key))
                for key in conn.scan_iter(match=room.root + ":*")
            }

    cache.delete(event_cache_key(event.slug))
    before = snapshot()
    with CaptureQueriesContext(connection) as queries:
        assert status_api(head_device, event, head).json() == {"status": "EXPIRED"}
        busy = status_api(tail_device, event, tail)
    assert sum('"events_event"' in query["sql"] for query in queries) == 1
    assert busy.status_code == 503
    assert busy.json()["code"] == "QUEUE_CLEANUP_PENDING"
    assert snapshot() == before
    assert cache.get(event_cache_key(event.slug)) == {
        "id": event.pk, "slug": event.slug, "is_published": True, "waiting_room_enabled": True,
    }


def test_heartbeat_rejects_two_credentials(redis_db, event, device):
    client = device()
    admitted = join_api(client, event).json()
    result = client.post(api_path(event, "heartbeat"), headers={
        "X-Queue-Ticket": admitted["queue_ticket"],
        "Authorization": f"Bearer {admitted['admission_token']}",
    })
    assert result.status_code == 400
    assert result.json()["code"] == "AMBIGUOUS_CREDENTIAL"
    assert result.headers["Cache-Control"] == "private, no-store"


def test_event_cache_hits_share_metadata_and_closing_invalidates(redis_db, event, device, django_capture_on_commit_callbacks):
    client = device()
    another_device = device()
    with CaptureQueriesContext(connection) as uncached:
        admitted = join_api(client, event).json()
    assert any('"events_event"' in query["sql"] for query in uncached)
    with CaptureQueriesContext(connection) as cached:
        assert join_api(another_device, event).status_code == 200
        assert status_api(another_device, event, admitted["queue_ticket"]).status_code == 200
        assert heartbeat_api(another_device, event, admitted["queue_ticket"]).status_code == 200
    assert not any('"events_event"' in query["sql"] for query in cached)

    with django_capture_on_commit_callbacks(execute=True) as callbacks:
        persisted_slug = event.slug
        event.slug = "unsaved-slug"
        event.waiting_room_enabled = False
        event.save(update_fields=["waiting_room_enabled"])
        event.slug = persisted_slug
        assert cache.get(event_cache_key(event.slug))["waiting_room_enabled"]
    assert len(callbacks) == 1
    assert cache.get(event_cache_key(event.slug)) is None
    for response in (
        join_api(client, event),
        status_api(client, event, admitted["queue_ticket"]),
        heartbeat_api(client, event, admitted["queue_ticket"]),
        client.post(api_path(event, "heartbeat"), headers={
            "Authorization": f"Bearer {admitted['admission_token']}",
        }),
        client.post(api_path(event, "leave"), headers={"X-Queue-Ticket": admitted["queue_ticket"]}),
    ):
        assert response.status_code == 404


def test_event_creation_rename_and_delete_invalidate_affected_slugs(redis_db, device, django_capture_on_commit_callbacks):
    client = device()
    new_event = Event(name="Renamed sale", slug="original", is_published=True, waiting_room_enabled=True)
    assert join_api(client, new_event).status_code == 404
    with django_capture_on_commit_callbacks(execute=True):
        new_event.save()
    assert join_api(client, new_event).status_code == 200
    original_slug = new_event.slug
    new_event.slug = "renamed"
    assert join_api(client, new_event).status_code == 404
    with django_capture_on_commit_callbacks(execute=True):
        new_event.save()
    assert cache.get(event_cache_key(original_slug)) is None
    assert join_api(client, new_event).status_code == 200
    with django_capture_on_commit_callbacks(execute=True):
        new_event.delete()
    assert join_api(client, new_event).status_code == 404


@pytest.mark.django_db(transaction=True)
def test_concurrent_event_cache_misses_issue_one_postgres_query(event, settings, monkeypatch):
    settings.WAITING_ROOM_EVENT_CACHE_WAIT_MS = 1500
    followers = 8
    start = Barrier(followers, timeout=5)
    load_event = metadata._read_event_metadata

    def slow_read(slug):
        result = load_event(slug)
        sleep(0.10)  # Leave the real query's result in flight while followers wait.
        return result

    monkeypatch.setattr(metadata, "_read_event_metadata", slow_read)

    def read():
        key = event_cache_key(event.slug)
        redis_id = cache._cache.get_client(write=True).client_id()
        assert cache.get(key, metadata.MISS) is metadata.MISS
        start.wait()
        try:
            with CaptureQueriesContext(connection) as captured:
                result = metadata.get_event_metadata(event.slug)
            event_queries = sum('"events_event"' in query["sql"] for query in captured)
            return redis_id, event_queries, result
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=followers) as pool:
        results = list(pool.map(lambda _: read(), range(followers)))
    assert len({redis_id for redis_id, _, _ in results}) == followers
    assert sum(queries for _, queries, _ in results) == 1
    assert all(result["id"] == event.pk for _, _, result in results)


def test_abandoned_event_cache_lock_expires_and_allows_fill(event, settings):
    settings.WAITING_ROOM_EVENT_CACHE_WAIT_MS = 1000
    key = event_cache_key(event.slug)
    lock = cache.make_key(metadata.fill_lock_key(key))
    url = settings.CACHES["default"]["LOCATION"]
    with Redis.from_url(url, single_connection_client=True) as crashed_worker:
        assert crashed_worker.set(lock, "abandoned-owner", nx=True, px=200)
        assert crashed_worker.pttl(lock) > 0
    # Disconnecting does not release the lock. The next caller waits for Redis TTL.
    with CaptureQueriesContext(connection) as queries:
        result = metadata.get_event_metadata(event.slug)
    assert result["id"] == event.pk
    assert sum('"events_event"' in query["sql"] for query in queries) == 1
    with Redis.from_url(url) as redis_client:
        assert not redis_client.exists(lock)


def test_event_cache_lock_contention_times_out_without_event_query(event, settings, device):
    client = device()
    settings.WAITING_ROOM_EVENT_CACHE_WAIT_MS = 40
    key = event_cache_key(event.slug)
    lock = cache.make_key(metadata.fill_lock_key(key))
    with Redis.from_url(settings.CACHES["default"]["LOCATION"]) as redis_client:
        assert redis_client.set(lock, "busy-owner", nx=True, px=5000)
        with CaptureQueriesContext(connection) as queries:
            response = join_api(client, event)
        assert not any('"events_event"' in query["sql"] for query in queries)
        assert response.status_code == 503
        assert response.json()["code"] == "EVENT_CACHE_BUSY"
        assert response.headers["Cache-Control"] == "private, no-store"
        assert int(response.headers["Retry-After"]) > 0
        assert redis_client.get(lock) == b"busy-owner"
        assert cache.get(key, metadata.MISS) is metadata.MISS


@pytest.mark.django_db(transaction=True)
def test_event_commit_revokes_inflight_fill_without_overwriting_or_unlocking_successor(event, settings, monkeypatch):
    settings.WAITING_ROOM_EVENT_CACHE_WAIT_MS = 400
    settings.WAITING_ROOM_EVENT_CACHE_LOCK_TTL_MS = 5000
    old_read = ThreadEvent()
    new_read = ThreadEvent()
    resume_old = ThreadEvent()
    resume_new = ThreadEvent()
    load_event = metadata._read_event_metadata

    def pause_after_postgres(slug):
        result = load_event(slug)
        if result["waiting_room_enabled"]:
            old_read.set()
            assert resume_old.wait(4)
        else:
            new_read.set()
            assert resume_new.wait(4)
        return result

    def refill():
        try:
            return metadata.get_event_metadata(event.slug)
        finally:
            connections.close_all()

    monkeypatch.setattr(metadata, "_read_event_metadata", pause_after_postgres)
    key = event_cache_key(event.slug)
    lock = cache.make_key(metadata.fill_lock_key(key))
    with Redis.from_url(settings.CACHES["default"]["LOCATION"]) as redis_client:
        with ThreadPoolExecutor(max_workers=2) as pool:
            try:
                stale = pool.submit(refill)
                assert old_read.wait(4)
                stale_owner = redis_client.get(lock)
                assert stale_owner is not None

                event.waiting_room_enabled = False
                event.save(update_fields=["waiting_room_enabled"])
                assert redis_client.get(lock) is None
                fresh = pool.submit(refill)
                assert new_read.wait(4)
                fresh_owner = redis_client.get(lock)
                assert fresh_owner is not None and fresh_owner != stale_owner

                resume_old.set()
                with pytest.raises(metadata.EventCacheBusy):
                    stale.result(timeout=3)
                assert redis_client.get(lock) == fresh_owner
                assert cache.get(key, metadata.MISS) is metadata.MISS
                resume_new.set()
                assert fresh.result(timeout=3)["waiting_room_enabled"] is False
            finally:
                resume_old.set()
                resume_new.set()
        assert redis_client.get(lock) is None
        assert cache.get(key)["waiting_room_enabled"] is False


def test_event_cache_outage_refuses_without_event_query(redis_db, settings, event, device):
    client = device()
    admitted = join_api(client, event).json()
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
        settings.CACHES = {
            **settings.CACHES,
            "default": {
                **settings.CACHES["default"],
                "LOCATION": f"redis://127.0.0.1:{port}/1",
            },
        }
        with CaptureQueriesContext(connection) as queries:
            responses = (
                join_api(client, event),
                status_api(client, event, admitted["queue_ticket"]),
                heartbeat_api(client, event, admitted["queue_ticket"]),
                client.post(api_path(event, "heartbeat"), headers={
                    "Authorization": f"Bearer {admitted['admission_token']}",
                }),
                client.post(api_path(event, "leave"), headers={"X-Queue-Ticket": admitted["queue_ticket"]}),
            )
        assert not any('"events_event"' in query["sql"] for query in queries)
        for response in responses:
            assert response.status_code == 503
            assert response.json()["code"] == "EVENT_CACHE_UNAVAILABLE"
            assert response.headers["Cache-Control"] == "private, no-store"


def test_metrics_do_not_log_credentials(monkeypatch, event, redis_db, device):
    client = device()
    lines = []
    monkeypatch.setattr(services.logger, "info", lines.append)
    key = uuid4().hex
    data = join_api(client, event, key).json()
    assert len(lines) == 2
    assert json.loads(lines[0])["admitted_users"] == 1
    assert json.loads(lines[1])["join_requests"] == 1
    assert all(secret not in "".join(lines) for secret in (
        key, data["queue_ticket"], data["admission_token"],
    ))
