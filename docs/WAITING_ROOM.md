# Waiting Room V1

Authenticated admission protects one hot sale at a time. The four Waiting Room routes require a Django session, and POST requests require CSRF. The event must be published and have Waiting Room enabled. Queue state is isolated per event. PostgreSQL persists only the minimal Event model. An admission lets the holder reach a future protected purchase API. It confers no ticket inventory or waitlist priority.

## Architecture

```mermaid
flowchart LR
    B["Browser<br/>Static waiting page"] --> CF["Cloudflare CDN<br/>Production edge"]
    CF --> N["NGINX<br/>Per-IP leaky bucket and connection cap"]
    N --> S["Shared HTML / versioned assets"]
    N --> D["Django / DRF<br/>Join, status, heartbeat, leave"]
    D --> Cache[("Redis DB 1<br/>Event metadata, 5s")]
    D -. "Fill lease owner" .-> PG[("PostgreSQL<br/>Event")]
    D --> R[("Redis DB 2<br/>FIFO + bucket + active leases")]
    D -.-> F["Future protected purchase API<br/>Verify token and live lease"]
    R -.-> F
```

Cloudflare is an external service. Local development sends requests directly to NGINX. The optional Compose `edge` profile starts NGINX and a local Django web container. NGINX connects to `web:8000` on the Compose network. The default Compose invocation still starts PostgreSQL and Redis only. The edge web container uses Django's development server.

## Local setup

Follow [ENVIRONMENT.md](ENVIRONMENT.md) to generate the local `.env`, then run:

```bash
uv sync --locked
docker compose up -d --wait
uv run --locked python manage.py migrate --noinput
docker compose --profile edge up -d --build edge
docker compose --profile edge exec -T edge nginx -t
```

Use Django Admin to create an Event with both flags on, or create a disposable demo event if the slug does not already exist:

```bash
uv run --locked python manage.py shell -c 'from events.models import Event; Event.objects.get_or_create(slug="demo", defaults={"name":"Demo sale","is_published":True,"waiting_room_enabled":True})'
```

Open `http://127.0.0.1:58080/waiting-room/?event=demo`. For Admin setup, run Django in WSL at `127.0.0.1:8000` and create an admin user with `manage.py createsuperuser` if needed. The optional edge can be stopped independently with `docker compose --profile edge stop edge web`.

## Redis key model

Keys use `eventflow:wr:v3:{event:<event_id>}` by default. Set the base prefix via `WAITING_ROOM_REDIS_PREFIX`; the application appends `:v3`. The rollout starts a new queue for authenticated users. Existing v1/v2 anonymous positions and tokens cannot be reused. Older keys are left in Redis for separate cleanup. Store credentials in headers and client storage, outside URLs and logs.

| Suffix | Type | Data |
| --- | --- | --- |
| `:seq` | String integer | Persistent per-event `INCR` sequence. |
| `:queue` | Sorted Set | Member is the random session ID, also used as the Queue Ticket. Score is sequence. |
| `:waiting` | Sorted Set | Session ID ordered by waiting deadline in Redis epoch milliseconds. |
| `:active` | Sorted Set | Session ID ordered by active lease deadline in Redis epoch milliseconds. |
| `:bucket` | Hash | Fractional token balance and last refill tick. |
| `:session:<id>` | Hash | Owner `user_id`, state, `expires_at`, `max_wait_until`, `max_active_until` (set at admission), lease version and original idempotency digest. |
| `:user:<user_id>` | String | The user's current session id, with TTL matching its live deadline. |
| `:idem:<user_id>:<sha256>` | String | Maps a user's event-scoped Idempotency-Key digest to a Queue Ticket. |

Redis DB 0 hosts the Celery broker, DB 1 the Django cache and DB 2 Waiting Room. These are logical databases on one instance. They share memory, CPU, disk and failure domains. Queue, sequence, bucket and session keys are admission state. Compose enables AOF and sets `maxmemory-policy noeviction`, with no fixed `maxmemory`. At a configured Redis memory limit writes can fail; cache or queue write errors return a safe 503. Size Redis before production and monitor memory, disk and Redis errors. An OS-level out-of-memory kill can make the whole instance unavailable. [Redis memory policies](https://redis.io/docs/latest/develop/reference/eviction/)

AOF uses the container data volume. It can restore state after a restart when the volume and AOF are intact. The default `appendfsync everysec` can lose recent writes on an abrupt failure. Volume loss or rollback can invalidate live leases or recover older state. The single instance provides no automatic failover. Plan backups, restore drills and an operational rule for reopening admission after data loss. [Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)

While a session is live, every device with the same logged-in user gets that session from Join, even when its Idempotency-Key differs. Join checks the live mapping, handles idempotency and creates a session atomically in Lua. Different users may use the same key without sharing a session. Leave and expiry remove the user mapping only if it still points to the terminating session. The original creation key and session remain through the replay window. Other device keys have replay TTL assigned when first seen. With no live session, replay can return a terminal state; use a fresh key to rejoin after `EXPIRED` or `LEFT`.

## Atomic operation

Every state transition runs in one Lua invocation. A write path that triggers dispatch does the following:

1. Reads one clock tick from Redis `TIME`. It removes at most `dispatch_batch_limit` expired waiting sessions and the same number of expired active records.
2. Join resolves an idempotency mapping or creates a session, assigns its `INCR` score, and sets `max_wait_until` and the initial idle deadline. A full live queue rejects new entries if one bounded dispatch cannot make room. A live waiting heartbeat renews the idle deadline before pruning and dispatch. Releasing an active lease also triggers dispatch.
3. Refills fractional bucket tokens from the stored timestamp, clamps the balance to capacity and counts unexpired active leases. The refill never credits backwards clock movement.
4. Examines at most `dispatch_batch_limit` FIFO heads. For each live head with a token and a free slot, removes the waiting entry, consumes one token, sets `max_active_until` to Redis admission time plus the configured maximum duration, and creates the lease with `expires_at = min(Redis now + lease TTL, max_active_until)`. A caller polling the tail can dispatch the head. It cannot spend its own token out of turn.
5. Persists the token balance and time, then returns caller state and aggregate counters. If an expiry backlog still makes the waiting rank unreliable, it returns a retryable `503 QUEUE_CLEANUP_PENDING`; later write requests continue bounded cleanup.

A waiting heartbeat requires a live Queue Ticket and renews `expires_at` to `min(Redis now + idle TTL, max_wait_until)`. It preserves the FIFO score and immutable maximum. An idle or absolute expiry makes that ticket terminal. A new idempotency key joins at the tail. A Queue Ticket heartbeat may return an admission granted by another request; in that case it leaves the active deadline alone.

A Bearer heartbeat validates the signature, lease version, token deadline and Redis live lease. A current token can renew `expires_at` to `min(max(current deadline, Redis now + lease TTL), max_active_until)`. The absolute cutoff never changes for an admitted session, even when the configuration changes. Replaying a still valid older token returns the current lease without extending it again. An expired token is rejected. On expiry, write requests and bounded pruning use the same cleanup to remove the active entry and its matching user mapping. The next bounded dispatch can admit the next eligible user. The expired user can join with a fresh idempotency key. Leave retains `LEFT` for retries and an active leave immediately attempts dispatch.

The active lifetime upgrade keeps Redis keys and admission signatures at `v3`. Existing waiting positions are preserved. A session admitted before the upgrade has no recorded admission time, so its current deadline remains valid and frozen until expiry. The configured lifetime applies to new admissions. Drain old web workers before routing traffic to the new workers so the old script cannot extend a lease without the cap. Redis keys and volumes can stay in place.

`GET status` reads state and rank. It performs no queue writes, pruning, dispatch or token refill. If stale entries make the rank uncertain, clients can retry after a write path performs cleanup.

## Event metadata cache

Django caches the Event ID, slug and publication/Waiting Room flags in Redis DB 1 for 5 seconds. Published, disabled and missing Events all share the same per-slug fill protocol. Cache hits only read Redis. On a miss, a worker claims a short `SET NX PX` lease, rechecks the cache and queries PostgreSQL only as the fill owner. Other workers poll Redis with jitter. If the fill is still pending at the wait deadline, they receive `503 EVENT_CACHE_BUSY` with `Retry-After`. If Redis is unavailable, requests receive `503 EVENT_CACHE_UNAVAILABLE` without an unlocked PostgreSQL fallback.

The Lua fill script checks the owner token before writing the cached value or releasing the lease. Creation, update and deletion invalidate both the value and its fill lease with a single Redis `DEL` in `transaction.on_commit`. A rename invalidates both slugs. A fill started before that invalidation cannot publish afterward, even if its database result arrives late. A stale owner also cannot release a successor's lease. `GET status` can warm the Event cache in DB 1; the queue, session and token state in DB 2 remain read-only.

Event writers should use normal model saves or explicitly invalidate after bulk writes that bypass signals. The database commit and Redis invalidation are separate operations: a read already in flight can see the previous metadata. If invalidation fails, an old fill may still publish before its lease expires, and the cached value then lives for the existing 5-second TTL. A query that outlasts its fill lease can overlap a successor query, but loses permission to publish. Deploy all workers together when switching from the previous cache implementation so no old worker can publish without the ownership check.

## API

All paths below use `/api/v1/events/{slug}/waiting-room/`. The API returns JSON. Requests must carry the Django session cookie, and POSTs must also send `X-CSRFToken`. An authenticated `GET /accounts/session/` supplies a masked CSRF token. Responses, including DRF errors, carry `Cache-Control: private, no-store`.

| Method and path | Headers | Success |
| --- | --- | --- |
| `POST join/` | `Idempotency-Key` | `200` with `queue_ticket` and the current state. Generate a random 22–128 character key using URL-safe ASCII, and persist it before sending. |
| `GET status/` | `X-Queue-Ticket` | `200` with current state. Read-only; no renewal, cleanup or dispatch. |
| `POST heartbeat/` | Exactly one of `X-Queue-Ticket` or `Authorization: Bearer <admission_token>` | A Queue Ticket renews a live wait and returns the latest state. A Bearer token renews a live active lease. |
| `POST leave/` | `X-Queue-Ticket` or `Authorization: Bearer <admission_token>` | `200 LEFT` for a live session and valid retries. An expired queue ticket returns `EXPIRED`. |

`WAITING` includes one-based `position`, `retry_after` in seconds, and `expires_at` in ISO 8601 UTC. `ADMITTED` includes `admission_token` and `expires_at`. The terminal responses contain `status`. Join additionally returns the original `queue_ticket` for each retained idempotency key.

| HTTP | Meaning |
| --- | --- |
| 400 | Missing or malformed idempotency key, or both heartbeat credentials submitted (`AMBIGUOUS_CREDENTIAL`). |
| 401 | Missing, malformed, wrong-event, expired or invalid admission credential. Unknown but well-formed Queue Tickets return `200 EXPIRED`. |
| 403 | Missing Django session (`LOGIN_REQUIRED`) or failed CSRF check. |
| 404 | Event missing, unpublished or disabled. |
| 429 | Live queue at capacity (`QUEUE_FULL`) or NGINX limit (generic edge response). |
| 503 | Waiting Room Redis unavailable (`WAITING_ROOM_UNAVAILABLE`), Event cache unavailable (`EVENT_CACHE_UNAVAILABLE`), Event cache fill timed out (`EVENT_CACHE_BUSY`), or bounded cleanup pending (`QUEUE_CLEANUP_PENDING`). |

The examples assume you have signed in and have a private cookie jar named `cookies.txt`. Replace the queue and admission tokens with the returned values.

```bash
ORIGIN=http://127.0.0.1:58080
BASE=$ORIGIN/api/v1/events/demo/waiting-room
KEY=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
CSRF=$(curl -fsS -b cookies.txt -c cookies.txt "$ORIGIN/accounts/session/" \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["csrf_token"])')
curl -fsS -b cookies.txt -X POST -H "X-CSRFToken: $CSRF" -H "Idempotency-Key: $KEY" "$BASE/join/"
curl -fsS -b cookies.txt -H 'X-Queue-Ticket: <queue_ticket>' "$BASE/status/"
curl -fsS -b cookies.txt -X POST -H "X-CSRFToken: $CSRF" -H 'X-Queue-Ticket: <queue_ticket>' "$BASE/heartbeat/"
curl -fsS -b cookies.txt -X POST -H "X-CSRFToken: $CSRF" -H 'Authorization: Bearer <admission_token>' "$BASE/heartbeat/"
curl -fsS -b cookies.txt -X POST -H "X-CSRFToken: $CSRF" -H 'X-Queue-Ticket: <queue_ticket>' "$BASE/leave/"
```

The browser redirects to login with a local `next` URL when the Django session is missing. It restores the ticket from tab-scoped `sessionStorage` partitioned by user and event, then uses `POST heartbeat` while waiting. Returning via Join from another device also resumes the queue while the session is live. The default cadence is 15 seconds plus 0–5 seconds jitter. The page stops waiting heartbeats on admission or leave. It backs off on 429/503 and network errors, and offers a fresh join after `EXPIRED`.

Queue Tickets and Admission Tokens require the matching logged-in user. Login identity comes from the server's Django session, even if the client sends a user ID. The signed Admission Token contains event ID, user ID, session ID, lease version and expiry. The purchase request endpoint authenticates the Django session, checks the Event and TicketType, and calls `WaitingRoom(event_id, request.user.id).verify_admission(token)` before creating a request. It returns 401 for invalid credentials and 503 if Waiting Room Redis is unavailable. See [Inventory reservations](INVENTORY.md#purchase-requests-api) for session limits and authorized replays.

## Local defaults

| Setting | Default |
| --- | --- |
| `WAITING_ROOM_REDIS_URL` | `redis://127.0.0.1:56380/2` |
| `WAITING_ROOM_REDIS_PREFIX` | `eventflow:wr` (application appends `:v3`) |
| `WAITING_ROOM_ADMISSION_RATE` | 5 tokens/s |
| `WAITING_ROOM_BUCKET_CAPACITY` | 10 tokens |
| `WAITING_ROOM_MAX_ACTIVE_SESSIONS` | 100 |
| `WAITING_ROOM_WAITING_IDLE_TTL` | 90 s of inactivity |
| `WAITING_ROOM_MAX_WAITING_DURATION` | 86,400 s since first join |
| `WAITING_ROOM_EVENT_CACHE_TTL` | 5 s |
| `WAITING_ROOM_EVENT_CACHE_LOCK_TTL_MS` | 2,000 ms |
| `WAITING_ROOM_EVENT_CACHE_WAIT_MS` | 250 ms for a contested fill |
| `WAITING_ROOM_ACTIVE_LEASE_TTL` | 600 s per active lease |
| `WAITING_ROOM_MAX_ACTIVE_DURATION` | 1800 s since admission (positive integer) |
| `WAITING_ROOM_DISPATCH_BATCH_LIMIT` | 100; valid range 1–1000 |
| `WAITING_ROOM_MAX_WAITING_SESSIONS` | 10,000 |
| `WAITING_ROOM_REPLAY_TTL` | 3600 s |
| `WAITING_ROOM_RETRY_AFTER` | 15 s |
| `WAITING_ROOM_REDIS_TIMEOUT` | 1 s |

Keep policy settings consistent across web workers. Active leases limit admitted sessions. Database SQL concurrency depends on requests per session, worker configuration and connection limits. These defaults are for local validation.

## Verification and metrics

```bash
WAITING_ROOM_EDGE_URL=http://127.0.0.1:58080 uv run --locked pytest -q
docker compose --profile edge logs --no-color --no-log-prefix web edge \
  | uv run --locked python scripts/waiting_room_metrics.py
```

Pytest integration tests use PostgreSQL and isolated key prefixes on real Redis. Concurrency cases use one connection per concurrent caller and assert that the server-side connection IDs differ. Only test-owned Redis keys are removed. The limiter tests start isolated NGINX containers using the local config with reduced test-only thresholds, a loopback upstream and diagnostic response headers. The normal edge config is also tested through its actual Django upstream.

Django emits structured API and Redis-operation records, and NGINX emits a credential-free access record with limiter outcomes. The summary computes API and Redis P50/P95/P99 from log samples, separates application and edge rejections, sums join and admission counts and reports per-event queue, live waiting/active and expiration metrics. `admission_rate` is the configured token rate. `admitted_users` counts grants during the log window; `queue_length` can include cleanup backlog, while `waiting_users` counts live entries. The log tool is for local analysis. Load tests and production thresholds remain open.

See [CDN deployment](CDN_DEPLOYMENT.md) for origin protection, caching and address handling.
