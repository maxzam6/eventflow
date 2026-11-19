import json
import socket
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, local
from time import monotonic, sleep
from uuid import uuid4

import pytest
from django.contrib import admin
from django.core import signing
from redis import Redis
from rest_framework.test import APIClient

from events.models import Event
from waiting_room import services

pytestmark = pytest.mark.django_db


@pytest.fixture
def redis_db(settings):
    prefix = f"eventflow:test:wr:{uuid4().hex}"
    settings.WAITING_ROOM_REDIS_PREFIX = prefix
    settings.WAITING_ROOM_BUCKET_CAPACITY = 10
    settings.WAITING_ROOM_ADMISSION_RATE = 0.001
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 100
    settings.WAITING_ROOM_WAITING_TICKET_TTL = 20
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


@pytest.fixture
def room(redis_db, event):
    return services.WaitingRoom(event.pk)


def api_path(event, operation):
    return f"/api/v1/events/{event.slug}/waiting-room/{operation}/"


def join_api(client, event, key=None):
    return client.post(api_path(event, "join"), headers={"Idempotency-Key": key or uuid4().hex})


def status_api(client, event, ticket):
    return client.get(api_path(event, "status"), headers={"X-Queue-Ticket": ticket})


def eventually(check, timeout=3):
    end = monotonic() + timeout
    while monotonic() < end:
        result = check()
        if result:
            return result
        sleep(0.04)
    pytest.fail("Redis deadline/refill condition did not become true")


def test_event_join_gating_and_private_cache_headers(redis_db, event):
    client = APIClient()
    assert admin.site.is_registered(Event)
    missing_key = client.post(api_path(event, "join"))
    assert missing_key.status_code == 400
    event.is_published = False
    event.save()
    unpublished = join_api(client, event)
    assert unpublished.status_code == 404
    event.is_published = True
    event.waiting_room_enabled = False
    event.save()
    disabled = join_api(client, event)
    assert disabled.status_code == 404
    event.waiting_room_enabled = True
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
    assert services.WaitingRoom(event.pk).verify_admission(checked.json()["admission_token"]).session_id == ticket
    for response in (missing_key, unpublished, disabled, joined, replay, checked):
        assert response.headers["Cache-Control"] == "private, no-store"


def test_fifo_position_and_leave_reentry(room, redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    room = services.WaitingRoom(event.pk)
    blocker = room.join(uuid4().hex)
    key = uuid4().hex
    first = room.join(key)
    second = room.join(uuid4().hex)
    third = room.join(uuid4().hex)
    assert blocker["status"] == "ADMITTED"
    waiting = [first, second, third]
    assert [row["position"] for row in waiting] == [1, 2, 3]
    assert redis_db.zrange(room.keys[0], 0, -1, withscores=True) == [
        (row["session_id"], float(sequence)) for sequence, row in enumerate(waiting, start=2)
    ]
    assert room.join(key)["session_id"] == first["session_id"]

    token = room.issue_token(blocker)
    assert room.leave(token=token)["status"] == "LEFT"
    assert room.leave(token=token)["status"] == "LEFT"
    assert room.status(third["session_id"])["position"] == 2
    assert room.status(first["session_id"])["status"] == "ADMITTED"
    assert room.leave(ticket=second["session_id"])["status"] == "LEFT"
    assert room.leave(ticket=second["session_id"])["status"] == "LEFT"
    assert room.status(third["session_id"])["position"] == 1
    rejoined = room.join(uuid4().hex)
    assert rejoined["position"] == 2
    assert rejoined["session_id"] != second["session_id"]


def test_events_have_independent_queues_and_buckets(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_BUCKET_CAPACITY = 1
    other = Event.objects.create(
        name="Other event", slug="other", is_published=True, waiting_room_enabled=True,
    )
    first_room, second_room = services.WaitingRoom(event.pk), services.WaitingRoom(other.pk)
    key = uuid4().hex
    first = first_room.join(key)
    second = second_room.join(key)
    assert first["status"] == second["status"] == "ADMITTED"
    assert first["session_id"] != second["session_id"]
    assert first_room.join(uuid4().hex)["position"] == 1
    assert second_room.join(uuid4().hex)["position"] == 1

def test_token_bucket_initial_capacity(room, settings, event):
    settings.WAITING_ROOM_BUCKET_CAPACITY = 2
    room = services.WaitingRoom(event.pk)
    assert [room.join(uuid4().hex)["status"] for _ in range(4)] == [
        "ADMITTED", "ADMITTED", "WAITING", "WAITING",
    ]


def test_token_bucket_refills_using_real_redis_time(room, settings, event):
    settings.WAITING_ROOM_BUCKET_CAPACITY = 1
    settings.WAITING_ROOM_ADMISSION_RATE = 2
    room = services.WaitingRoom(event.pk)
    assert room.join(uuid4().hex)["status"] == "ADMITTED"
    queued = room.join(uuid4().hex)
    assert queued["status"] == "WAITING"
    eventually(lambda: room.status(queued["session_id"])["status"] == "ADMITTED")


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
    room = services.WaitingRoom(event.pk)
    keys = [uuid4().hex for _ in range(12)]
    requests = keys + [keys[-1]] * 6
    results = parallel_calls(monkeypatch, settings.WAITING_ROOM_REDIS_URL, requests, room.join)
    by_key = defaultdict(set)
    for key, row in zip(requests, results, strict=True):
        by_key[key].add(row["session_id"])
    assert all(len(ids) == 1 for ids in by_key.values())
    assert len(set.union(*by_key.values())) == len(keys)
    assert int(redis_db.get(room.keys[3])) == len(keys)
    assert redis_db.zcard(room.keys[2]) == 4
    scores = [score for _, score in redis_db.zrange(room.keys[0], 0, -1, withscores=True)]
    assert scores == list(range(5, 13))


def test_concurrent_dispatch_preserves_fifo_and_active_limit(redis_db, settings, event, monkeypatch):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 3
    room = services.WaitingRoom(event.pk)
    blockers = [room.join(uuid4().hex)["session_id"] for _ in range(3)]
    requests = [room.join(uuid4().hex)["session_id"] for _ in range(8)]
    assert redis_db.zrange(room.keys[0], 0, -1) == requests
    for ticket in blockers:
        room.leave(ticket=ticket)
    parallel_calls(monkeypatch, settings.WAITING_ROOM_REDIS_URL, requests[::-1], room.status)
    assert set(redis_db.zrange(room.keys[2], 0, -1)) == set(requests[:3])
    assert redis_db.zrange(room.keys[0], 0, -1) == requests[3:]


def test_expired_active_lease_releases_slot(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_ACTIVE_LEASE_TTL = 1
    room = services.WaitingRoom(event.pk)
    admitted = room.join(uuid4().hex)
    waiting = room.join(uuid4().hex)
    assert waiting["status"] == "WAITING"
    eventually(lambda: room.status(waiting["session_id"])["status"] == "ADMITTED")
    assert room.status(admitted["session_id"])["status"] == "EXPIRED"
    with pytest.raises(services.InvalidCredential):
        room.verify_admission(room.issue_token(admitted))


def test_bounded_pruning_does_not_block_expired_head(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_WAITING_TICKET_TTL = 1
    settings.WAITING_ROOM_DISPATCH_BATCH_LIMIT = 1
    room = services.WaitingRoom(event.pk)
    blocker = room.join(uuid4().hex)
    expired = [room.join(uuid4().hex) for _ in range(4)]
    settings.WAITING_ROOM_WAITING_TICKET_TTL = 10
    room = services.WaitingRoom(event.pk)
    survivor = room.join(uuid4().hex)
    assert survivor["position"] == 5

    def past_deadline():
        seconds, micros = redis_db.time()
        return seconds * 1000 + micros // 1000 >= expired[-1]["expires_at"]

    eventually(past_deadline)
    room.leave(ticket=blocker["session_id"])
    assert room.status(survivor["session_id"])["status"] == "BUSY"
    eventually(lambda: room.status(survivor["session_id"])["status"] == "ADMITTED")
    for row in expired:
        assert room.status(row["session_id"])["status"] == "EXPIRED"


def test_heartbeat_issues_fresh_claim_and_honors_original_expiry(redis_db, settings, event):
    client = APIClient()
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
    room = services.WaitingRoom(event.pk)
    initial = services.decode_admission(event.pk, old["admission_token"])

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
        "event_id": event.pk, "session_id": joined["session_id"], "lease_id": "x" * 43,
        "expires_at": joined["expires_at"],
    }, salt=services.TOKEN_SALT)
    for invalid in (bad_claim, wrong_lease):
        with pytest.raises(services.InvalidCredential):
            room.verify_admission(invalid)
    with pytest.raises(services.InvalidCredential):
        services.WaitingRoom(event.pk + 1).verify_admission(token)
    redis_db.zrem(room.keys[2], joined["session_id"])
    with pytest.raises(services.InvalidCredential):
        room.verify_admission(token)


def test_redis_unavailable_fails_closed(room, settings, event):
    client = APIClient()
    token = room.issue_token(room.join(uuid4().hex))
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
        settings.WAITING_ROOM_REDIS_URL = f"redis://127.0.0.1:{port}/2"
        for response in (join_api(client, event), client.post(api_path(event, "heartbeat"),
                headers={"Authorization": f"Bearer {token}"})):
            assert response.status_code == 503
            assert response.json()["code"] == "WAITING_ROOM_UNAVAILABLE"
            assert response.headers["Cache-Control"] == "private, no-store"
        with pytest.raises(services.WaitingRoomUnavailable):
            room.verify_admission(token)


def test_queue_full_rejects_new_join_but_allows_replay(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_MAX_WAITING_SESSIONS = 1
    client = APIClient()
    assert join_api(client, event).json()["status"] == "ADMITTED"
    key = uuid4().hex
    waiting = join_api(client, event, key).json()
    assert waiting["status"] == "WAITING"
    assert join_api(client, event, key).json()["queue_ticket"] == waiting["queue_ticket"]
    response = join_api(client, event)
    assert response.status_code == 429
    assert response.json()["code"] == "QUEUE_FULL"
    assert int(response.headers["Retry-After"]) > 0
    assert response.headers["Cache-Control"] == "private, no-store"


def test_metrics_do_not_log_credentials(monkeypatch, event, redis_db):
    lines = []
    monkeypatch.setattr(services.logger, "info", lines.append)
    key = uuid4().hex
    data = join_api(APIClient(), event, key).json()
    assert len(lines) == 2
    assert json.loads(lines[0])["admitted_users"] == 1
    assert json.loads(lines[1])["join_requests"] == 1
    assert all(secret not in "".join(lines) for secret in (
        key, data["queue_ticket"], data["admission_token"],
    ))
