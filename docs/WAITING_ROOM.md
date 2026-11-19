# Waiting Room V1

Phase 1 implements anonymous admission for published events with Waiting Room enabled. PostgreSQL persists only the minimal Event model. An admission lets the holder reach a future protected purchase API. It confers no ticket inventory or waitlist priority.

## Architecture

```mermaid
flowchart LR
    B["Browser<br/>Static waiting page"] --> CF["Cloudflare CDN<br/>Production edge"]
    CF --> N["NGINX<br/>Per-IP leaky bucket and connection cap"]
    N --> S["Shared HTML / versioned assets"]
    N --> D["Django / DRF<br/>Join, status, heartbeat, leave"]
    D --> PG[("PostgreSQL<br/>Event")]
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

All keys start with `eventflow:wr:v1:{event:<event_id>}`. The prefix is configurable. Store request credentials only in headers and client storage. Do not include them in URLs or logs.

| Suffix | Type | Data |
| --- | --- | --- |
| `:seq` | String integer | Persistent per-event `INCR` sequence. |
| `:queue` | Sorted Set | Member is the random session ID, also used as the Queue Ticket. Score is sequence. |
| `:waiting` | Sorted Set | Session ID ordered by waiting deadline in Redis epoch milliseconds. |
| `:active` | Sorted Set | Session ID ordered by active lease deadline in Redis epoch milliseconds. |
| `:bucket` | Hash | Fractional token balance and last refill tick. |
| `:session:<id>` | Hash | State, deadline, lease version and idempotency digest. |
| `:idem:<sha256>` | String | Maps one event-scoped Idempotency-Key digest to its original Queue Ticket. |

Redis DB 0 hosts the Celery broker, DB 1 the Django cache and DB 2 Waiting Room. Logical databases share the same CPU, memory and I/O. Waiting Room uses redis-py directly. Production sizing should account for active state and retained idempotency records, and an eviction or data loss policy must preserve the fail-closed semantics of the lease check. Current deployment targets one Redis instance.

While a session is live, its records are retained through the deadline plus the replay window. After leave or expiry cleanup, terminal state and the idempotency mapping remain for the replay window. A replay during retention returns the original ticket and current state, including terminal state. Once the retention window elapses, replay safety for that old key ends. Start a new attempt with a new key after seeing `EXPIRED` or `LEFT`.

## Atomic operation

Every state transition runs in one Lua invocation. A join/status invocation does the following:

1. Reads one clock tick from Redis `TIME`. It removes at most `dispatch_batch_limit` expired waiting sessions and the same number of expired active records.
2. Join finds an existing idempotency mapping or creates a session and assigns its `INCR` score. A full live waiting queue rejects new entries if one bounded dispatch cannot make room. Status selects the supplied session for the eventual reply.
3. Refills fractional bucket tokens from the stored timestamp, clamps the balance to capacity and counts unexpired active leases. The refill never credits backwards clock movement.
4. Examines at most `dispatch_batch_limit` FIFO heads. For each live head with a token and a free slot, removes the waiting entry, consumes one token, writes admission state and creates its active lease. A caller polling the tail can dispatch the head. It cannot spend its own token out of turn.
5. Persists the token balance and time, then returns caller state and aggregate counters. If an expiry backlog still makes the waiting rank unreliable, it returns a retryable `503 QUEUE_CLEANUP_PENDING`; other polls continue bounded cleanup.

Heartbeat validates the signature first, then checks lease version, token deadline and the Redis live lease in the script. It extends the Redis lease and returns a newly signed token. Previously issued tokens keep their original deadline. Repeating heartbeat with a still valid older token returns the current lease without extending it again. Leave removes either the queue membership or the active lease and retains the terminal `LEFT` state for retries. The next join or poll can dispatch the next user. Explicit expiry checks and live lease counts work even before stale index entries are pruned.

## API

All paths below use `/api/v1/events/{slug}/waiting-room/`. The API returns JSON. Responses, including DRF errors, carry `Cache-Control: private, no-store`.

| Method and path | Headers | Success |
| --- | --- | --- |
| `POST join/` | `Idempotency-Key` | `200` with `queue_ticket` and the current state. Generate a random 22–128 character key using URL-safe ASCII, and persist it before sending. |
| `GET status/` | `X-Queue-Ticket` | `200` with current state. |
| `POST heartbeat/` | `Authorization: Bearer <admission_token>` | `200 ADMITTED` with a new token and expiry. |
| `POST leave/` | `X-Queue-Ticket` or `Authorization: Bearer <admission_token>` | `200 LEFT` for a live session and valid retries. An expired queue ticket returns `EXPIRED`. |

`WAITING` includes one-based `position`, `retry_after` in seconds, and `expires_at` in ISO 8601 UTC. `ADMITTED` includes `admission_token` and `expires_at`. The terminal responses contain `status`. Join additionally returns the original `queue_ticket` for each retained idempotency key.

| HTTP | Meaning |
| --- | --- |
| 400 | Missing or malformed idempotency key. |
| 401 | Missing, malformed, wrong-event, expired or invalid admission credential. Unknown but well-formed Queue Tickets return `200 EXPIRED`. |
| 404 | Event missing, unpublished or disabled. |
| 429 | Live queue at capacity (`QUEUE_FULL`) or NGINX limit (generic edge response). |
| 503 | Redis unavailable (`WAITING_ROOM_UNAVAILABLE`) or bounded cleanup still pending (`QUEUE_CLEANUP_PENDING`). The backend fails closed. |

Examples use placeholders for the returned tokens:

```bash
BASE=http://127.0.0.1:58080/api/v1/events/demo/waiting-room
KEY=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
curl -fsS -X POST -H "Idempotency-Key: $KEY" "$BASE/join/"
curl -fsS -H "X-Queue-Ticket: <queue_ticket>" "$BASE/status/"
curl -fsS -X POST -H "Authorization: Bearer <admission_token>" "$BASE/heartbeat/"
curl -fsS -X POST -H "X-Queue-Ticket: <queue_ticket>" "$BASE/leave/"
```

The browser saves credentials in tab-scoped `sessionStorage`, reuses them on refresh and adds 0–5 seconds jitter to a minimum 15-second polling interval. Waiting TTL is an absolute deadline; polls do not extend it. The page stops polling after admission, so a browser left idle doesn't hold its slot forever. A future purchase flow can call heartbeat while active.

Queue Tickets, idempotency keys and Admission Tokens are anonymous **bearer credentials** in this design. A holder can use them. Separate tabs or devices may acquire separate sessions. Admission Token signing includes event ID, session ID, lease version and expiry; it does not hide the payload. A future protected endpoint must look up the event and call `WaitingRoom(event.pk).verify_admission(token)`. Treat `InvalidCredential` as denied and `WaitingRoomUnavailable` as a fail-closed 503. Always enforce separate purchase authorization and transactional inventory rules.

## Local defaults

| Setting | Default |
| --- | --- |
| `WAITING_ROOM_REDIS_URL` | `redis://127.0.0.1:56380/2` |
| `WAITING_ROOM_REDIS_PREFIX` | `eventflow:wr:v1` |
| `WAITING_ROOM_ADMISSION_RATE` | 5 tokens/s |
| `WAITING_ROOM_BUCKET_CAPACITY` | 10 tokens |
| `WAITING_ROOM_MAX_ACTIVE_SESSIONS` | 100 |
| `WAITING_ROOM_WAITING_TICKET_TTL` | 90 s |
| `WAITING_ROOM_ACTIVE_LEASE_TTL` | 600 s |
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

Pytest integration tests use PostgreSQL and isolated key prefixes on real Redis. Concurrency cases use one connection per concurrent caller and assert that the server-side connection IDs differ. Only test-owned Redis keys are removed.

Django emits structured API and Redis-operation records, and NGINX emits a credential-free access record with limiter outcomes. The summary computes API and Redis P50/P95/P99 from log samples, separates application and edge rejections, sums join and admission counts and reports per-event queue, live waiting/active and expiration metrics. `admission_rate` is the configured token rate. `admitted_users` counts grants during the log window; `queue_length` can include cleanup backlog, while `waiting_users` counts live entries. The log tool is for local analysis. Load tests and production thresholds remain open.

See [CDN deployment](CDN_DEPLOYMENT.md) for origin protection, caching and address handling.
