import json
import socket
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event as ThreadEvent, local
from time import monotonic, sleep
from uuid import uuid4

import pytest
from django.contrib import admin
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


@pytest.fixture
def room(redis_db, event):
    return services.WaitingRoom(event.pk)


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


def test_event_join_gating_and_private_cache_headers(redis_db, event, django_capture_on_commit_callbacks):
    client = APIClient()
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
    left = room.leave(token=token)
    assert left["status"] == "LEFT"
    assert left["admitted_users"] == 1
    assert redis_db.zrange(room.keys[2], 0, -1) == [first["session_id"]]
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
    expired = redis_ms(redis_db) - 1
    redis_db.zadd(room.keys[2], dict.fromkeys(blockers, expired))
    parallel_calls(monkeypatch, settings.WAITING_ROOM_REDIS_URL, requests[::-1], room.waiting_heartbeat)
    assert set(redis_db.zrange(room.keys[2], 0, -1)) == set(requests[:3])
    assert redis_db.zrange(room.keys[0], 0, -1) == requests[3:]


def test_expired_active_lease_releases_slot(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_ACTIVE_LEASE_TTL = 1
    room = services.WaitingRoom(event.pk)
    admitted = room.join(uuid4().hex)
    waiting = room.join(uuid4().hex)
    assert waiting["status"] == "WAITING"
    eventually(lambda: room.waiting_heartbeat(waiting["session_id"])["status"] == "ADMITTED")
    assert room.status(admitted["session_id"])["status"] == "EXPIRED"
    with pytest.raises(services.InvalidCredential):
        room.verify_admission(room.issue_token(admitted))


def test_bounded_pruning_does_not_block_expired_head(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_WAITING_IDLE_TTL = 1
    settings.WAITING_ROOM_DISPATCH_BATCH_LIMIT = 1
    room = services.WaitingRoom(event.pk)
    blocker = room.join(uuid4().hex)
    expired = [room.join(uuid4().hex) for _ in range(4)]
    settings.WAITING_ROOM_WAITING_IDLE_TTL = 10
    room = services.WaitingRoom(event.pk)
    survivor = room.join(uuid4().hex)
    assert survivor["position"] == 5

    def past_deadline():
        seconds, micros = redis_db.time()
        return seconds * 1000 + micros // 1000 >= expired[-1]["expires_at"]

    eventually(past_deadline)
    room.leave(ticket=blocker["session_id"])
    assert room.status(survivor["session_id"])["status"] == "BUSY"
    eventually(lambda: room.waiting_heartbeat(survivor["session_id"])["status"] == "ADMITTED")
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


def test_waiting_heartbeat_preserves_fifo_and_renews_after_original_90_seconds(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_WAITING_IDLE_TTL = 90
    room = services.WaitingRoom(event.pk)
    room.join(uuid4().hex)  # Keep the only active slot occupied.
    client = APIClient()
    first = join_api(client, event).json()
    second = join_api(client, event).json()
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
    assert status_api(client, event, second["queue_ticket"]).json()["position"] == 2
    assert int(redis_db.hget(key, "expires_at")) > old_deadline
    assert int(redis_db.hget(key, "max_wait_until")) == maximum
    assert redis_db.zrange(room.keys[0], 0, -1, withscores=True) == scores


def test_idle_expiry_cannot_restore_position_or_duplicate_idempotent_join(redis_db, settings, event):
    settings.WAITING_ROOM_MAX_ACTIVE_SESSIONS = 1
    settings.WAITING_ROOM_WAITING_IDLE_TTL = 1
    settings.WAITING_ROOM_MAX_WAITING_SESSIONS = 1
    room = services.WaitingRoom(event.pk)
    room.join(uuid4().hex)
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
    room = services.WaitingRoom(event.pk)
    room.join(uuid4().hex)
    waiting = room.join(uuid4().hex)
    ticket = waiting["session_id"]
    maximum = int(redis_db.hget(session_key(room, ticket), "max_wait_until"))
    assert room.waiting_heartbeat(ticket)["expires_at"] == maximum
    eventually(lambda: redis_ms(redis_db) >= maximum)
    assert room.waiting_heartbeat(ticket)["status"] == "EXPIRED"


def test_status_fills_event_cache_without_writing_room_state(redis_db, settings, event):
    settings.WAITING_ROOM_BUCKET_CAPACITY = 1
    settings.WAITING_ROOM_ADMISSION_RATE = 2
    room = services.WaitingRoom(event.pk)
    room.join(uuid4().hex)
    head = room.join(uuid4().hex)["session_id"]
    tail = room.join(uuid4().hex)["session_id"]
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
    client = APIClient()
    with CaptureQueriesContext(connection) as queries:
        assert status_api(client, event, head).json() == {"status": "EXPIRED"}
        busy = status_api(client, event, tail)
    assert sum('"events_event"' in query["sql"] for query in queries) == 1
    assert busy.status_code == 503
    assert busy.json()["code"] == "QUEUE_CLEANUP_PENDING"
    assert snapshot() == before
    assert cache.get(event_cache_key(event.slug)) == {
        "id": event.pk, "slug": event.slug, "is_published": True, "waiting_room_enabled": True,
    }


def test_heartbeat_rejects_two_credentials(redis_db, event):
    client = APIClient()
    admitted = join_api(client, event).json()
    result = client.post(api_path(event, "heartbeat"), headers={
        "X-Queue-Ticket": admitted["queue_ticket"],
        "Authorization": f"Bearer {admitted['admission_token']}",
    })
    assert result.status_code == 400
    assert result.json()["code"] == "AMBIGUOUS_CREDENTIAL"
    assert result.headers["Cache-Control"] == "private, no-store"


def test_event_cache_hits_share_metadata_and_closing_invalidates(redis_db, event, django_capture_on_commit_callbacks):
    client = APIClient()
    with CaptureQueriesContext(connection) as uncached:
        admitted = join_api(client, event).json()
    assert any('"events_event"' in query["sql"] for query in uncached)
    with CaptureQueriesContext(connection) as cached:
        assert join_api(APIClient(), event).status_code == 200
        assert status_api(APIClient(), event, admitted["queue_ticket"]).status_code == 200
        assert heartbeat_api(APIClient(), event, admitted["queue_ticket"]).status_code == 200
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


def test_event_creation_rename_and_delete_invalidate_affected_slugs(redis_db, django_capture_on_commit_callbacks):
    client = APIClient()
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


def test_event_cache_lock_contention_times_out_with_503_without_postgres(event, settings):
    settings.WAITING_ROOM_EVENT_CACHE_WAIT_MS = 40
    key = event_cache_key(event.slug)
    lock = cache.make_key(metadata.fill_lock_key(key))
    with Redis.from_url(settings.CACHES["default"]["LOCATION"]) as redis_client:
        assert redis_client.set(lock, "busy-owner", nx=True, px=5000)
        with CaptureQueriesContext(connection) as queries:
            response = join_api(APIClient(), event)
        assert not queries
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


def test_event_cache_outage_refuses_without_database_queries(redis_db, settings, event):
    client = APIClient()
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
        assert not queries
        for response in responses:
            assert response.status_code == 503
            assert response.json()["code"] == "EVENT_CACHE_UNAVAILABLE"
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
