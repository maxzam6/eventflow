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

## Durable reservation service

Use `inventory.reservation_service.reserve_inventory(...)` from outside an existing database transaction. It commits a `PENDING` request to PostgreSQL, takes a row lock for that request, calls the Lua engine, and commits the original outcome. A successful hold and its confirmed request are committed together. `HELD` and `INSUFFICIENT_STOCK` replay their original result. Changing the user, ticket type, quantity, or TTL for the same global request UUID returns `IDEMPOTENCY_CONFLICT`.

A Redis timeout or a failed final database commit leaves the outcome unconfirmed. Retry with the same request UUID and arguments. If Redis retained its original result, the retry records that result without deducting again. After a Redis rebuild, a still-PENDING request is eligible for processing because PostgreSQL never confirmed an outcome. It may then receive a different reservation ID or result. A replayed `HELD` describes the original outcome even after the reservation becomes terminal.

Use `release_reservation(id)` and `expire_reservation(id)` for durable state transitions. PostgreSQL and Redis recognize `HELD`, `RELEASED`, `EXPIRED`, and `CONSUMED`. The last three are terminal. Only `HELD` can restore stock. Expiry uses Redis TIME and restores stock once. `Inventory.due_reservation_ids(limit=...)` lists a bounded batch for a caller to process explicitly. A future purchase caller must require a valid Waiting Room Admission Token before creating a new inventory request. The caller also owns sale eligibility. Consumption remains a model state in this stage.

The raw Lua engine is an internal Redis primitive. Use the durable entry points for application writes. Direct Redis or database edits bypass coordination and must be suspended during recovery. If Redis acknowledges a change that PostgreSQL fails to record, retry the original operation. Recovery refuses a negative balance caused by inconsistent durable records.

## Initialization worker

Creating or enabling a ticket type through Django model save records an initialization job in the same transaction. The commit callback publishes a Celery task. The worker uses the committed capacity and retains any existing stock. A missed publish or interrupted task remains visible to the periodic scan. The job stores each attempt and its next retry time. Redis failures retry up to five attempts with minimum delays of 5, 10, 20, and 40 seconds. Beat scans every 15 seconds, so an attempt can occur after its minimum delay.

Run the existing worker and one Beat process in separate terminals with the application environment:

```bash
uv run --locked celery -A eventflow worker --loglevel=INFO
uv run --locked celery -A eventflow beat --loglevel=INFO
```

Previously initialized tickets, tickets with durable reservations or confirmed requests, and tickets with surviving Redis inventory fragments require recovery if their stock key is missing. A `RECOVERY_REQUIRED` job waits for operator recovery. A `FAILED` job exhausted its attempts and requires investigation. Bulk ticket writes bypass the model's job creation. The migration queues existing ticket types and treats them as having possible Redis history.

## Recovery

Deploy the new code and migration, then drain Stage 4A writers and suspend any direct database or Redis edits. Confirm that PostgreSQL contains the authoritative reservation ledger for the namespace. Stage 4A could accept holds without recording them. The command detects surviving unjournaled Redis history and refuses to replace it. If that history was already lost, reconcile it from independent records before confirming recovery.

```bash
uv run --locked python manage.py rebuild_inventory --check
uv run --locked python manage.py rebuild_inventory --confirm
```

Both modes take an exclusive PostgreSQL advisory lock. If writers are still active, lock acquisition fails and the command can be rerun when those transactions drain. `--check` prints a read-only plan. `--confirm` commits a durable pause and sets the Redis maintenance key. The command uses Redis TIME, subtracts unexpired `HELD` and all `CONSUMED` quantities from capacity, and changes expired holds to `EXPIRED` in PostgreSQL. Before replacing any key, the command compares surviving request parameters and original outcomes with PostgreSQL. It checks each ticket's reservation hash and expiry index in both directions, including state, membership, ticket ownership, and deadline. An intact Redis outcome for a PENDING request is persisted during recovery. A surviving HELD outcome must have a matching HELD record and expiry score. PENDING requests with no surviving Redis outcome can be retried by UUID after reopening.

The command compares each rebuilt stock count, reservation hash, expiry index and request index against the plan before reopening writes. If a hold crosses its deadline during verification, the command keeps the pause and reports that a fresh run is needed. A failed preflight preserves the original Redis keys. A failure during `--confirm` leaves the committed pause in PostgreSQL. Correct the reported issue and rerun `--check` and `--confirm`. If a failure happens after keys were replaced and PostgreSQL has conflicting state, reconcile the surviving records before rerunning. The exclusive session lock requires a direct PostgreSQL connection or session pooling.
