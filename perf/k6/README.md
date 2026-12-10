# EventFlow k6 Performance Test Suite

Grafana k6 performance test scripts aligned with EventFlow's actual Django/DRF APIs, Redis Lua engines, and NGINX edge configuration.

> **Safety notice**: All scripts default to loopback (`http://127.0.0.1:58080`) and refuse non-loopback targets unless `ALLOW_NON_LOOPBACK=1` is explicitly provided. **Never** run against production, never connect real payment providers, and never commit real credentials or pre-seeded session files.

## Directory Layout

```text
perf/k6/
  config.js                     # Env-driven config, Baseline/Staged profiles, native UUID/idempotency helpers
  helpers/
    auth.js                     # Per-VU Django Session + CSRF authentication (sessions_file or login)
    metrics.js                  # Custom business metrics separated from k6 built-in HTTP metrics
  scenarios/
    waiting-room.js             # Scenario A: Waiting Room join -> status -> heartbeat -> leave
    admission.js                # Scenario B: Concurrent admission, token verification, idempotency, stock contention
    orders.js                   # Scenario C: Reserve -> purchase quote -> create order -> query -> cancel (200/202/409, NO payment)
  tools/
    prepare_perf_data.py        # Isolated per-run event/ticket/user/session provisioning (ephemeral stack only)
    check_convergence.py        # Read-only post-run DB/Redis/Celery convergence gate before teardown
  .env.example                  # Configurable environment template (no hardcoded secrets)
  README.md                     # This guide
```

## Local k6 Binaries

Portable Grafana k6 `v2.4.0` binaries are installed strictly on the D: drive (zero C: drive writes):

- **WSL / Linux (recommended for WSL repo)**: `/mnt/d/Tools/k6/linux/k6` (`k6 v2.4.0, linux/amd64`) — reads WSL paths directly without UNC path issues.
- **Windows**: `D:\Tools\k6\k6.exe` (`k6 v2.4.0, windows/amd64`) — use against native `D:\` NTFS delivery copies (e.g. `D:\EventFlow-review\Stage-2C.2-M2-0a6b797\phase-2-k6-delivery\perf\k6\`).

## Test Data Lifecycle (Create -> Isolate -> Converge -> Destroy)

Every performance run MUST follow a strict 4-stage lifecycle. **Never clean up by deleting business rows from PostgreSQL or flushing a shared Redis instance.**

1. **Isolated Dedicated Environment**:
   - Start dedicated ephemeral containers (no named persistent volumes) for PostgreSQL, Redis, Django web, optional Celery worker/beat (for reservation expiry convergence), and optional NGINX edge on isolated loopback ports (e.g. `127.0.0.1:58280`).
   - Use a dedicated database name (e.g. `eventflow_perf_<run_id>`), dedicated `WAITING_ROOM_REDIS_PREFIX=eventflow:wr:perf-<run_id>`, `PAYMENT_EMULATOR_ENABLED=0`, `PAYMENT_M2_LOCAL=0`, and `TICKET_PRICE_CURRENCY=USD` matching `TARGET_CURRENCY=USD`.
2. **Automated Per-Run Provisioning (`tools/prepare_perf_data.py`)**:
   - After `manage.py migrate --noinput`, run `prepare_perf_data.py --confirm-isolated --run-id <run_id> ...` inside the isolated `web` container.
   - Creates a unique `Event` (`slug=perf-<run_id>`), unique `TicketType` initialized through `inventory.tasks.initialize_ticket_type`, and `N >= maxVUs` isolated users (`perf_u_<run_id>_0001..NNNN`) with real Django sessions in Redis DB 3.
   - Exports an untracked `sessions.json` (`0600`) and `manifest.json` outside Git.
3. **Post-Run Convergence Gate (`tools/check_convergence.py`)**:
   - Run `check_convergence.py --manifest <manifest.json>` (strictly read-only).
   - Verifies:
     - PostgreSQL: 0 `PENDING` `InventoryRequest`, 0 `HELD` `Reservation`, 0 `DISPATCHING` `ReservationExpiryIntent`, 0 `PENDING_PAYMENT`/`RECONCILING` `Order`, 0 `PREPARED`/`DISPATCHING` `OrderReleaseIntent`, 0 unexpected `PaymentAttempt`/`PaymentDispatchOutbox`/`PaymentSuccessIntent`, `InventoryInitialization=SUCCEEDED`, `writes_paused=False`.
     - Redis DB 0 (Celery broker): `celery`, `payment_execution`, `payment_fulfillment` queue lengths all `0`.
     - Redis DB 2 (Waiting Room): `queue`, `waiting`, `active` ZCARD all `0` for `event_id`.
     - Redis DB 4 (Inventory): `stock == capacity - (HELD + CONSUMED)`, `expiry` ZCARD == `HELD` count, no `maintenance` key.
   - Note on Scenario B (`admission.js`): reservations remain `HELD` until expiry; allow the isolated expiry worker (or short `INVENTORY_RESERVATION_TTL_SECONDS` in the ephemeral stack) to expire holds and re-run `check_convergence.py` until exit code `0` (`READY_FOR_EPHEMERAL_TEARDOWN`).
4. **Teardown**:
   - Only after `check_convergence.py` exits `0` (or un-converged anomalies are archived for investigation), destroy the dedicated ephemeral containers, network, and temporary session/manifest files.

## Scenarios & Business Side Effects

| Scenario | Script | Endpoints Exercised | Expected Business Side Effects |
| --- | --- | --- | --- |
| **A: Waiting Room** | `scenarios/waiting-room.js` | `POST /waiting-room/join/`, `GET /status/`, `POST /heartbeat/`, `POST /leave/` | Creates/updates Redis DB 2 waiting-room keys (`:seq`, `:queue`, `:waiting`, `:active`, `:bucket`, `:session:*`, `:user:*`, `:idem:*`); warms Redis DB 1 Event metadata cache; reads `auth_user` in PostgreSQL via `SessionAuthentication`. No inventory/order/payment writes. |
| **B: Concurrent Admission** | `scenarios/admission.js` | Scenario A + `POST /api/v1/events/<slug>/purchase-requests/` (+ idempotent replay & single-use reuse probe) | Decrements Redis DB 4 ticket stock, writes `InventoryRequest` and `Reservation (HELD)` in PostgreSQL & Redis DB 4. Consumes admission session once per `HELD` / `INSUFFICIENT_STOCK`. Holds remain `HELD` until expiry/release. No order or payment writes. |
| **C: Order Lifecycle** | `scenarios/orders.js` | Scenario B reserve + `POST /reservations/<id>/purchase-requests/`, `POST /purchase-requests/<id>/orders/`, `GET /orders/<id>/`, `GET /orders/`, `POST /orders/<id>/cancel/` | Writes `InventoryRequest`, `Reservation`, `PurchaseRequest (CURRENT)`, `Order (PENDING_PAYMENT -> CANCELLED)`, and `OrderReleaseIntent (APPLIED)` in PostgreSQL, releasing stock in Redis DB 4 upon cancellation. **Zero payment attempts or provider calls.** |

### Scenario C Cancel (`200` / `202` / `409`) Semantics & Custom Metrics

`POST /api/v1/orders/<order_id>/cancel/` (`orders/views.py`) returns:

- **`200` (`code: "CANCELLED"`)**: Immediately confirms `order.status === "CANCELLED"`, then verifies persisted state via `GET /api/v1/orders/<order_id>/`. Increments `ef_ord_cancelled_immediate_200_total` & `ef_ord_cancelled_total`, marks `ef_ord_cancel_success_rate = true` and `ef_ord_cancel_converged_rate = true`.
- **`202` (`code: "ORDER_TRANSITION_PENDING"`)**: Increments `ef_ord_transition_pending_202_total` and does **not** mark success; polls `GET /api/v1/orders/<order_id>/` up to `CANCEL_POLL_MAX_ATTEMPTS` / `CANCEL_POLL_TIMEOUT_MS` (interval `CANCEL_POLL_INTERVAL`):
  - Converges to `CANCELLED` -> `ef_ord_cancelled_after_202_total`, `ef_ord_cancelled_total`, `ef_ord_cancel_convergence_ms`, `ef_ord_cancel_success_rate = true`, `ef_ord_cancel_converged_rate = true`.
  - Converges to `EXPIRED` -> `ef_ord_expired_after_202_total`, `ef_ord_cancel_success_rate = false`, `ef_ord_cancel_converged_rate = true` (classified separately; not cancel success).
  - Converges to unexpected state (`RECONCILING`/`PAID`/`SUPERSEDED`) -> `ef_ord_cancel_unexpected_terminal_total`, `ef_ord_cancel_success_rate = false`, `ef_ord_cancel_converged_rate = false`.
  - Timeout without convergence -> `ef_ord_cancel_timeout_total`, `ef_ord_cancel_success_rate = false`, `ef_ord_cancel_converged_rate = false`, `ef_ord_flow_success_rate = false`.
- **`409`**:
  - `code: "ORDER_EXPIRED"` -> `ef_ord_expired_409_total` (expiry race, not counted as cancel success).
  - Known business denials (`ORDER_CANCELLATION_CONFLICT`, `ORDER_CANCELLATION_REJECTED`, `ORDER_RECONCILING`, `ORDER_PAYMENT_ATTEMPT_EXISTS`, `ORDER_ALREADY_PAID`, `ORDER_SUPERSEDED`, `ORDER_NOT_CANCELLABLE`) -> `ef_ord_cancel_denied_409_total`.
  - Unknown `409` or other non-2xx -> `ef_ord_unexpected_status_total` (or `429`/`503` backpressure counters).

> Note on k6 `http_req_failed`: k6 counts any HTTP status >= 400 in built-in `http_req_failed`. In Scenario B, intentional `409 ADMISSION_ALREADY_USED` single-use checks and `409 INSUFFICIENT_STOCK` contention responses are expected; evaluate business health via the separated `ef_*` metrics (`ef_*_unexpected_status_total == 0`).

## Test Profiles (`TEST_MODE`)

- **`baseline` (`TEST_MODE=baseline`)**: Ramps `0 -> VUS` over `RAMP_UP`, holds `DURATION`, ramps down `RAMP_DOWN`.
- **`staged` (`TEST_MODE=staged`)**: Ramps `STAGED_TARGET_1 -> STAGED_TARGET_2 -> STAGED_TARGET_3`, holding each step `STAGED_HOLD_DURATION`.
- **SLO Thresholds**: `thresholds` in `config.js` is intentionally empty (`{}`). Formal P95/P99, RPS, and error-rate SLOs remain **TBD** pending Max/GPT review after Baseline runs.

## Minimal HTTP Smoke Test Commands (DO NOT RUN UNTIL APPROVED)

Prerequisites (in a dedicated ephemeral stack after Max approves Smoke Test):
1. Start ephemeral PostgreSQL, Redis, Django web (`TICKET_PRICE_CURRENCY=USD`, `WAITING_ROOM_REDIS_PREFIX=eventflow:wr:perf-smoke01`, `PAYMENT_EMULATOR_ENABLED=0`, `PAYMENT_M2_LOCAL=0`), and optional NGINX edge on `http://127.0.0.1:58280`.
2. Run `manage.py migrate --noinput`.
3. Provision isolated data with `tools/prepare_perf_data.py --confirm-isolated --run-id smoke01 --users 4 --capacity 10 --sessions-out /tmp/smoke01-sessions.json --manifest-out /tmp/smoke01-manifest.json`.

### Smoke A — Waiting Room (`VUS=1`, 1 iteration via short window)

```bash
/mnt/d/Tools/k6/linux/k6 run \
  -e BASE_URL=http://127.0.0.1:58280 \
  -e TEST_MODE=baseline -e VUS=1 -e RAMP_UP=1s -e DURATION=8s -e RAMP_DOWN=2s \
  -e REQUEST_INTERVAL=0.5 -e WR_HEARTBEAT_ROUNDS=1 \
  -e AUTH_MODE=sessions_file -e SESSIONS_FILE=/tmp/smoke01-sessions.json \
  -e EVENT_SLUG=perf-smoke01 \
  perf/k6/scenarios/waiting-room.js
```

Expected: `ef_wr_joined_total >= 1`, `ef_wr_left_total >= 1`, `ef_wr_unexpected_status_total == 0`, `ef_wr_flow_success_rate == 1.00`, `check_convergence.py` reports Waiting Room `queue/waiting/active == 0`.

### Smoke B — Concurrent Admission + Finite Stock Contention (`VUS=2`)

```bash
/mnt/d/Tools/k6/linux/k6 run \
  -e BASE_URL=http://127.0.0.1:58280 \
  -e TEST_MODE=baseline -e VUS=2 -e RAMP_UP=1s -e DURATION=10s -e RAMP_DOWN=2s \
  -e REQUEST_INTERVAL=0.5 -e ADMISSION_POLL_MAX_ATTEMPTS=10 \
  -e REPLAY_IDEMPOTENCY=1 -e VERIFY_SINGLE_USE_ADMISSION=1 \
  -e AUTH_MODE=sessions_file -e SESSIONS_FILE=/tmp/smoke01-sessions.json \
  -e EVENT_SLUG=perf-smoke01 -e TICKET_TYPE_ID=<from_manifest> -e RESERVE_QUANTITY=1 \
  perf/k6/scenarios/admission.js
```

Expected: `ef_adm_token_issued_total >= 2`, `ef_adm_reserve_held_total >= 2` (or `ef_adm_insufficient_stock_409_total` if capacity exhausted), `ef_adm_idempotent_replay_ok_rate == 1.00`, `ef_adm_single_use_enforced_rate == 1.00`, `ef_adm_unexpected_status_total == 0`.

### Smoke C — Order Lifecycle without Payment (`VUS=1`)

```bash
/mnt/d/Tools/k6/linux/k6 run \
  -e BASE_URL=http://127.0.0.1:58280 \
  -e TEST_MODE=baseline -e VUS=1 -e RAMP_UP=1s -e DURATION=10s -e RAMP_DOWN=2s \
  -e REQUEST_INTERVAL=0.5 -e CANCEL_POLL_MAX_ATTEMPTS=10 -e CANCEL_POLL_INTERVAL=1 -e CANCEL_POLL_TIMEOUT_MS=15000 \
  -e AUTH_MODE=sessions_file -e SESSIONS_FILE=/tmp/smoke01-sessions.json \
  -e EVENT_SLUG=perf-smoke01 -e TICKET_TYPE_ID=<from_manifest> -e RESERVE_QUANTITY=1 -e TARGET_CURRENCY=USD \
  perf/k6/scenarios/orders.js
```

Expected: `ef_ord_purchase_created_total == ef_ord_created_total >= 1`, `ef_ord_cancelled_total == ef_ord_created_total`, `ef_ord_cancel_timeout_total == 0`, `ef_ord_cancel_success_rate == 1.00`, `ef_ord_unexpected_status_total == 0`, and `check_convergence.py --manifest /tmp/smoke01-manifest.json` exits `0` (`READY_FOR_EPHEMERAL_TEARDOWN`) with 0 payment rows and full stock restored.
