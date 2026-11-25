# Inventory reservations

`TicketType.capacity` is the configured total for a ticket type. PostgreSQL has no live available count. `Reservation` is the durable schema, with a UUID primary key that can receive the Redis reservation ID and a globally unique UUID request ID. This stage exposes the Redis engine and the PostgreSQL schema. The caller that writes the durable record and coordinates failures across the two stores is a later integration.

## Redis keys

The local engine uses `INVENTORY_REDIS_URL` (default `redis://127.0.0.1:56380/4`) and `INVENTORY_REDIS_TIMEOUT` (default 1 second). Compose uses DB 4 on the existing Redis server.

| Key | Type | Data |
| --- | --- | --- |
| `eventflow:inventory:v1:{ticket_type:<id>}:stock` | String | Available quantity. Its presence marks an initialized ticket type. |
| `eventflow:inventory:v1:{ticket_type:<id>}:reservations` | Hash | Reservation UUID to its current state, quantity and Redis deadline. |
| `eventflow:inventory:v1:{ticket_type:<id>}:expiry` | Sorted set | Active reservation UUIDs scored by deadline in Redis epoch milliseconds. |
| `eventflow:inventory:v1:requests` | Hash | Request UUID to its input parameters and original reserve result. |

All keys must be on one Redis instance for Lua to enforce global request IDs alongside per-ticket stock. The global request index and terminal reservations are retained for replay in this stage. These records grow until a retention policy is defined.

## Engine operations

- `Inventory.reserve(request_id, user_id=..., quantity=..., ttl_ms=...)` validates a positive whole quantity. In one Lua call it checks the request ID and stock, claims the UUID proposed by the caller library, decrements stock, creates the hold and indexes its deadline from Redis TIME. It preserves the original `HELD` or `INSUFFICIENT_STOCK` result for an identical request. Changing the user, ticket type, quantity or TTL for the same request ID returns `IDEMPOTENCY_CONFLICT`. A replayed `HELD` describes the original outcome even after the reservation becomes terminal.
- `Inventory.release(reservation_id)` restores stock and removes the expiry index entry only for a `HELD` reservation. Repeated calls return the stored terminal state.
- `Inventory.expire(reservation_id)` performs the same atomic stock restoration with an `EXPIRED` result once Redis TIME reaches the deadline. Before that it returns `NOT_DUE`. `Inventory.due_reservation_ids(limit=...)` lists a bounded batch for a caller to process explicitly. Stock returns when a caller releases or expires the hold.
- A missing stock key fails closed. Redis errors raise `InventoryUnavailable`. The engine is intended for trusted callers. A future purchase entry point owns authorization and sale eligibility.

## Initialization and recovery

Creating or enabling a `TicketType` through Django model save schedules initialization after the database commit. The callback reads the committed capacity. Repeated initialization preserves live stock, even if the configured capacity changes. A committed capacity edit requires an explicit reconciliation to change Redis stock. Bulk writes bypass model signals. The explicit `initialize_ticket_type(ticket_type_id)` entry point can retry bootstrap for an inventory known to be new.

If the stock key is missing while Redis holds or an expiry index remain, initialization returns `RECOVERY_REQUIRED`. The Django initializer also refuses bootstrap when stock is missing and durable reservations exist. After Redis data loss, pause inventory writers before calling `prepare_rebuild(ticket_type_id)` to read the configured capacity and persisted reservations. It only reads PostgreSQL. Applying a rebuilt stock balance, expiry index and original request outcomes requires a separate recovery operation. Confirm that the durable records are complete before using them to restore stock.
