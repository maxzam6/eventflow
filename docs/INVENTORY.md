# Inventory reservations

PostgreSQL stores configured ticket capacity, the durable reservation ledger, original request outcomes, and initialization jobs. Redis holds the live available quantity. The same reservation UUID identifies a hold in both stores. Each PostgreSQL reservation has one protected relationship to its inventory request through the existing `request_id` column. Migration `0003_reservation_request_relation` reports orphaned or inconsistent historical records and stops before adding the foreign key.

## Redis keys

The engine uses `INVENTORY_REDIS_URL` (default `redis://127.0.0.1:56380/4`) and `INVENTORY_REDIS_TIMEOUT` (default 1 second). Compose uses DB 4 on the existing Redis server.

| Key | Type | Data |
| --- | --- | --- |
| `eventflow:inventory:v1:{ticket_type:<id>}:stock` | String | Available quantity. Its presence marks an initialized ticket type. |
| `eventflow:inventory:v1:{ticket_type:<id>}:reservations` | Hash | Reservation UUID to its current state, quantity and Redis deadline. |
| `eventflow:inventory:v1:{ticket_type:<id>}:expiry` | Sorted set | Held reservations scored by deadline in Redis epoch milliseconds. |
| `eventflow:inventory:v1:requests` | Hash | Global request UUID to its input fingerprint and original reserve result. |
| `eventflow:inventory:v1:maintenance` | String | Present while the Lua engine is closed for recovery. |

The global request index and ticket keys share one Redis instance. Original request outcomes and terminal reservations are retained for replay and recovery. Their storage grows until a retention policy is defined.

## Purchase requests API

Send `POST /api/v1/events/<slug>/purchase-requests/` with a logged-in Django session and a valid CSRF token. Send `Authorization: Bearer <admission_token>` for a new request and `Idempotency-Key: <canonical UUID>` for every submission. Use a JSON body with exactly two fields.

```json
{"ticket_type_id": 12, "quantity": 2}
```

The service takes the buyer identity from the Django session. The reservation TTL comes from `INVENTORY_RESERVATION_TTL_SECONDS` and defaults to 900 seconds. A new request requires a published event with Waiting Room enabled and an active ticket type for that event.

A confirmed hold returns HTTP 201, including on replay.

```json
{
  "request_id": "a23b5d27-0d0e-49fc-9ecf-2536ffd01be1",
  "reservation_id": "70da5fe9-2ffd-4919-946d-eb0afa899cb3",
  "status": "HELD",
  "expires_at": "2026-11-30T04:15:00+00:00",
  "available": 4
}
```

| HTTP | Code |
| --- | --- |
| 400 | `INVALID_REQUEST` |
| 401 | `INVALID_CREDENTIAL` |
| 403 | `LOGIN_REQUIRED` or a Django CSRF rejection |
| 404 | `TICKET_UNAVAILABLE` |
| 409 | `IDEMPOTENCY_CONFLICT`, `ADMISSION_ALREADY_USED`, or `INSUFFICIENT_STOCK` |
| 503 | `WAITING_ROOM_UNAVAILABLE`, `INVENTORY_UNAVAILABLE`, or `INVENTORY_PAUSED` |

`INSUFFICIENT_STOCK` includes `request_id`, `status` and the original `available` count. It consumes the admission session because it is a confirmed purchase request.

## Durable reservation service

The application entry point is `inventory.reservation_service.submit_purchase_request(...)`. It first looks up existing requests by UUID and checks the logged-in owner, event, ticket type and quantity. An authorized replay uses the original result or resumes PENDING with the stored TTL. A matching replay remains available after the token expires or sale eligibility changes. A legacy PENDING request with null admission fields must present a valid token to attach admission and continue. A legacy confirmed request with null admission fields requires operator review.

For a new purchase request, admission takes effect when `WaitingRoom.verify_admission()` successfully validates the token and live lease in Redis. The request may proceed if the lease expires after that check, including before PostgreSQL creates the PENDING row. A token or lease that is already expired when checked is rejected. The service records the session ID and the verified token's signed deadline in `admission_expires_at`. PostgreSQL enforces one request per admission session, including when multiple calls passed Redis verification before the lease expired.

Redis inventory I/O runs outside a PostgreSQL transaction under a shared session-level advisory lock that excludes recovery. A separate database transaction commits the original result and its reservation together. Purchase writes return `INVENTORY_PAUSED` if recovery holds the exclusive lock.

A Redis timeout or a failed final database commit leaves the outcome unconfirmed. Retry with the same request UUID and arguments. If Redis retained its original result, the retry records that result without deducting again. After a Redis rebuild, a still-PENDING request is eligible for processing because PostgreSQL never confirmed an outcome. It may then receive a different reservation ID or result. A replayed `HELD` describes the original outcome even after the reservation becomes terminal.

Use `release_reservation(id)` and `expire_reservation(id)` for durable state transitions. PostgreSQL and Redis recognize `HELD`, `RELEASED`, `EXPIRED`, and `CONSUMED`. The last three are terminal. Only `HELD` can restore stock. Expiry uses Redis TIME and restores stock once. `Inventory.due_reservation_ids(limit=...)` lists a bounded batch for a caller to process explicitly. The purchase endpoint requires a valid Waiting Room Admission Token before creating a new inventory request. Consumption remains a model state in this stage.

The raw Lua engine is an internal Redis primitive. Use the durable entry points for application writes. Direct Redis or database edits bypass coordination and must be suspended during recovery. If Redis acknowledges a change that PostgreSQL fails to record, retry the original operation. Recovery refuses a negative balance caused by inconsistent durable records.

## PostgreSQL connection pooling

Purchase coordination and `rebuild_inventory` require the same PostgreSQL backend session from advisory lock acquisition through release. Both direct PostgreSQL connections and PgBouncer session pooling (`pool_mode = session`) are supported. PgBouncer transaction pooling is unsupported because it can return the backend to the pool after the lock-acquisition statement. Django's `get_autocommit()` check only reports the connection's transaction mode and cannot detect PgBouncer's pooling mode. [PgBouncer pooling modes and feature map](https://www.pgbouncer.org/features.html)

The shared lock stays held during Redis I/O and the PostgreSQL transaction that records the result. The lock context calls the matching unlock in `finally` on normal completion and exceptions. If the connection terminates, PostgreSQL releases the lock when its backend session ends. [PostgreSQL 17 advisory locks](https://www.postgresql.org/docs/17/explicit-locking.html#ADVISORY-LOCKS)

## Initialization worker

Creating or enabling a ticket type through Django model save records an initialization job in the same transaction. The commit callback publishes a Celery task. The worker uses the committed capacity and retains any existing stock. A missed publish or interrupted task remains visible to the periodic scan. The job stores each attempt and its next retry time. Redis failures retry up to five attempts with minimum delays of 5, 10, 20, and 40 seconds. Beat scans every 15 seconds, so an attempt can occur after its minimum delay.

Run the existing worker and one Beat process in separate terminals with the application environment:

```bash
uv run --locked celery -A eventflow worker --loglevel=INFO
uv run --locked celery -A eventflow beat --loglevel=INFO
```

Previously initialized tickets, tickets with durable reservations or confirmed requests, and tickets with surviving Redis inventory fragments require recovery if their stock key is missing. A `RECOVERY_REQUIRED` job waits for operator recovery. A `FAILED` job exhausted its attempts and requires investigation. Bulk ticket writes bypass the model's job creation. The migration queues existing ticket types and treats them as having possible Redis history.

## Reservation expiry worker

Beat schedules an expiry scan every 15 seconds. Each run selects at most 100 due PostgreSQL `HELD` reservations ordered by deadline and ID. The scan excludes reservations with a `DISPATCHING` expiry intent before applying the batch limit. Migration `0005_reservation_due_index` adds the partial index for the scan.

Deploy the worker in this order.

1. Stop Beat. Drain in-flight tasks and stop the old workers.
2. Apply database migrations, including `inventory.0006_reservation_expiry_intent`.
3. Start the new workers.
4. Start Beat.

The worker uses Redis TIME to verify the deadline and commits a `DISPATCHING` intent before calling Lua. Lua checks the deadline, returns stock, removes the expiry index member, and records an `EXPIRED` receipt atomically. PostgreSQL then confirms the reservation and the intent in one transaction.

If Lua succeeds and PostgreSQL confirmation fails, the intent remains `DISPATCHING`. The ordinary scan skips it. Run `rebuild_inventory --check` to review the recovery plan, then run `rebuild_inventory --confirm` to replay the original operation UUID and confirm the terminal state.

Each scan with a backlog logs `pending_expiry_intents` and `oldest_wait_seconds`. The age is measured from the oldest pending intent's creation time. A missed tick or paused write gate leaves due holds without a dispatching intent eligible for a later scan.

## Recovery

Deploy the new code and migration, then drain Stage 4A writers and suspend any direct database or Redis edits. Confirm that PostgreSQL contains the authoritative reservation ledger for the namespace. Stage 4A could accept holds without recording them. The command detects surviving unjournaled Redis history and refuses to replace it. If that history was already lost, reconcile it from independent records before confirming recovery.

```bash
uv run --locked python manage.py rebuild_inventory --check
uv run --locked python manage.py rebuild_inventory --confirm
```

Both modes take an exclusive PostgreSQL advisory lock. If writers are still active, lock acquisition fails and the command can be rerun when those transactions drain. `--check` prints a read-only plan. `--confirm` commits a durable pause and sets the Redis maintenance key. The command uses Redis TIME, subtracts unexpired `HELD` and all `CONSUMED` quantities from capacity, and changes expired holds to `EXPIRED` in PostgreSQL. Before replacing any key, the command compares surviving request parameters and original outcomes with PostgreSQL. It checks each ticket's reservation hash and expiry index in both directions, including state, membership, ticket ownership, and deadline. An intact Redis outcome for a PENDING request is persisted during recovery. A surviving HELD outcome for a PENDING request must have a matching HELD record and expiry score. PENDING requests with no surviving Redis outcome can be retried by UUID after reopening.

For a legacy expiry without an intent, recovery can reconcile a confirmed PostgreSQL `HELD` reservation against a surviving Redis `EXPIRED` record. The original Redis request fingerprint and response must match PostgreSQL. The terminal record must match the reservation ID, ticket, quantity, and deadline. Redis TIME must have reached the deadline, the expiry member must be gone, and the ticket's live stock must agree with the audited reservation records. Other mismatches fail preflight. The report counts these verified mismatches under `reconciled_expiries`, within `expired_holds`. The rebuild computes the new balance and records the terminal state before reopening.

The command compares each rebuilt stock count, reservation hash, expiry index and request index against the plan before reopening writes. If a hold crosses its deadline during verification, the command keeps the pause and reports that a fresh run is needed. A failed preflight preserves the original Redis keys. A failure during `--confirm` leaves the committed pause in PostgreSQL. Correct the reported issue and rerun `--check` and `--confirm`. If a failure happens after keys were replaced and PostgreSQL has conflicting state, reconcile the surviving records before rerunning.
