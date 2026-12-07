# Payment dispatch outbox

Create the payment attempt through `create_payment_attempt_with_outbox()`. It
copies the order's locked terms and writes both records in one PostgreSQL
transaction. Payment eligibility and Provider execution belong to the payment
service and worker stages.

The dispatcher scans expired `PUBLISHING` leases first, then due `PENDING`
rows up to the batch limit. Each scan uses the corresponding partial index
predicate and orders by due time, creation time and ID. PostgreSQL time controls
eligibility, leases, retries and publication timestamps. The row locks use
`FOR UPDATE SKIP LOCKED` and are released before contacting Redis. Success
and failure updates require the same lease token that was issued at claim.
A lease lost before publication is skipped when detected.

The local Compose broker uses Redis database 0 with AOF enabled.
Broker acceptance means the Redis publication call returned successfully. The
call says nothing about worker execution or durability across Redis failures.
The dispatcher sends only `payment_attempt_id`, as a UUID string, to
`payments.execute_payment_attempt`. The task is reserved for Stage 2C. If the
broker accepted a message and the process died before the PostgreSQL update,
another dispatcher will publish again after lease expiry. A caught timeout can
also have accepted the message and is scheduled for retry. The Stage 2C worker
must execute idempotently using the PaymentAttempt UUID.

### Activation

Leave `PAYMENT_OUTBOX_DISPATCH_ENABLED` unset during Stage 2B. With the flag
off, Beat omits the scan and a scan invoked directly or left in the queue does
no work. The producer declares a dedicated `payment_execution` queue without
subscribing the existing default workers to it.

After deploying Stage 2C, start a worker that registers
`payments.execute_payment_attempt` and consumes `payment_execution` explicitly
(`celery -A eventflow worker -Q payment_execution`). Verify its registration
and subscription before setting `PAYMENT_OUTBOX_DISPATCH_ENABLED=1` on both
Beat and the default worker that runs the scan. Restart those processes to load
the flag. Beat scans every 15 seconds and expires queued scan messages after 15
seconds. To stop new scans, disable the flag on the same processes and restart
them. Leave the execution worker available to drain already accepted messages.

| Environment variable | Default | Purpose |
| --- | ---: | --- |
| `PAYMENT_OUTBOX_BATCH_SIZE` | 10 | Total claims per scan |
| `PAYMENT_OUTBOX_LEASE_SECONDS` | 120 | Time before a publication claim can be reclaimed |
| `PAYMENT_OUTBOX_SOCKET_TIMEOUT_SECONDS` | 3 | Redis connect and socket I/O timeouts for publication |
| `PAYMENT_OUTBOX_RETRY_BASE_SECONDS` | 5 | Initial exponential retry delay before jitter |
| `PAYMENT_OUTBOX_RETRY_MAX_SECONDS` | 300 | Maximum retry delay |

The dispatcher disables Kombu publish retries and bounds individual Redis
socket operations. Several socket operations or a stalled process can still
outlast a lease. The token prevents a stale dispatcher from overwriting a new
claim, while duplicate delivery remains possible. A failed publication returns
the row to `PENDING` with a uniformly randomized delay between half and all of
the capped exponential delay. It preserves any earlier `published_at` and stores
only `BROKER_UNAVAILABLE`, `PUBLISH_TIMEOUT` or `PUBLISH_ERROR` as its error
summary. A crash or database update failure leaves a recoverable expired lease.
Rows already marked `PUBLISHED` are outside this scan. Recovery of messages
subsequently lost by the broker belongs to a later stage.

### Payment and order lifecycle

Payment creation requires an unpaid `PENDING_PAYMENT` order, a `HELD`
reservation and open payment and reservation windows. PostgreSQL checks the
actual time after taking both row locks. A release intent for the order or an
in-flight reservation expiry blocks creation. Every earlier attempt on the
reservation must be `FAILED`. A new order starts at attempt 1, and retries
advance the last number for that order by exactly one. The INSERT trigger
enforces the same rules, including for direct PaymentAttempt inserts.

Payment creation, order replacement and cancellation take the shared
inventory advisory lock before row locks. Row locks are acquired in this
order: Reservation, Order, OrderReleaseIntent, then PaymentAttempt when an
attempt row needs to be updated. The reservation row lock serializes
direct PaymentAttempt inserts with these writers. Payment creation and direct
inserts share the same advisory lock that excludes inventory recovery. Readers may conservatively observe a payment just before it becomes
`FAILED`. That terminal state cannot revert or be deleted.

Any non-failed attempt on the reservation blocks ordinary cancellation and
replacement. A closed Order payment window leaves the reservation and Redis
stock alone. Reservation expiry still returns due stock through the existing
inventory flow, including recovery. It marks the order `EXPIRED` when all
attempts have failed or there is no payment history. It sets
`RECONCILING` when there is an unresolved or successful attempt, leaving its
payment state intact. Reconciliation also blocks ordinary cancellation and
replacement.

Stage 2C must recheck the ledger before charging, reconcile outstanding
provider results, and handle a successful payment against an expired
reservation through compensation. Broker retries can duplicate messages.
Execution must use the PaymentAttempt UUID for idempotency. This stage
provides no end-to-end exactly-once payment guarantee.

### Historical payment and release conflicts

Inventory recovery checks all non-failed payment attempts on a reservation,
including attempts on another order for the same reservation.

- **PREPARED release**. Recovery verifies the surviving Redis request,
  reservation, expiry index and stock evidence. A release receipt,
  inconsistent evidence or missing evidence stops recovery. With valid
  evidence, `--check` reports the planned termination in
  `payment_conflict_rejections` without writes. `--confirm` rejects the
  obsolete intent after verifying the rebuilt snapshot and acknowledging
  reopening Redis writes. If the reservation is due or expiry is already
  dispatching, the ordinary expiry confirmation owns state transitions,
  including moving a pending order to `RECONCILING` when payment is non-failed.
- **DISPATCHING release**. Recovery stops before replay or inventory
  replacement. Any surviving receipt and payment state are preserved.
- **APPLIED release**. Recovery stops and requires provider reconciliation.
  Operators must preserve the original ledger and receipt while checking the
  provider result. A confirmed payment may require a refund or compensation.

For conflicts that stop recovery, `--check` leaves the existing maintenance
state unchanged. `--confirm` keeps PostgreSQL writes paused and the Redis
maintenance key set. Recovery does not infer a failed payment or move an
already released order to another state.

### Read-only conflict audit

Run `python manage.py audit_payment_release_conflicts` against a PostgreSQL
ledger with the payment and inventory tables already installed, and its
corresponding inventory Redis. The optional `--database` selects a configured
PostgreSQL alias. Inventory Redis still comes from
`INVENTORY_REDIS_URL`. The command immediately exits with an error if it
cannot acquire the exclusive inventory advisory lock. It holds the lock
during a PostgreSQL read-only, repeatable-read transaction and reads Redis
with GET, HGET and ZSCORE. It preserves both maintenance gates.

The JSON report starts with the audit time, database alias, maintenance
states, totals by status and conflict totals by release status and Redis
classification. The `conflicts` array contains each PREPARED, DISPATCHING or
APPLIED release with a non-failed payment attempt on its reservation. Each row
contains the release, order and reservation identifiers and states, the
reservation ticket type, quantity and expiry, and any expiry intent. The full
payment history for that reservation includes attempt IDs and numbers, order
IDs, providers, timestamps, status and `is_non_failed`. Redis evidence includes
reservation status, operation ID and type, release decision time, expiry
membership and score, stock, original request result status and maintenance
state. Unknown or unreadable values use null where applicable. The report
excludes provider payment IDs, customer information and raw Redis documents.

| Redis classification | Observed evidence |
| --- | --- |
| `NO_REDIS_RECORD` | The reservation hash entry is absent. |
| `HELD_WITHOUT_RELEASE_RECEIPT` | A matching held record carries no release operation. |
| `MATCHING_RELEASE_RECEIPT` | Reservation identity, quantity and deadline match, the operation UUID matches the intent, the release decision precedes the deadline, and the terminal record is outside the expiry index. |
| `RELEASE_RECEIPT_OTHER_OPERATION` | A release record carries a valid decision time and a different operation UUID. Evidence for this intent is incomplete. |
| `INCOMPLETE_RELEASE_EVIDENCE` | The release evidence is missing required fields or conflicts with the state, deadline or expiry index. |
| `EXPIRE_RECEIPT` | The tagged expiry receipt matches the durable expiry intent and reservation. |
| `MALFORMED_REDIS_RECORD` | The reservation entry is unreadable or disagrees with its durable identity or deadline. |
| `REDIS_UNAVAILABLE` | Redis could not be read. PostgreSQL findings remain available. |
| `UNKNOWN` | The available evidence does not establish one of the other observations. |

A PREPARED intent with a Redis release receipt and any APPLIED conflict are
marked `CRITICAL`. For DISPATCHING with a matching receipt, verify PostgreSQL
commit history and the operation UUID. For APPLIED, reconcile the actual
provider result and check every order on the reservation before any decision
about compensation. Redis may be incomplete and a matching receipt can only
describe an inventory operation. It cannot establish whether an external
payment succeeded. The audit offers no automatic repair.
