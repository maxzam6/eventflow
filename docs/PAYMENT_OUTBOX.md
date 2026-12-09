# Payment dispatch outbox

Create the payment attempt through `create_payment_attempt_with_outbox()`. It
copies the order's locked terms and writes both records in one PostgreSQL
transaction. Payment eligibility and Provider execution belong to the payment
service and worker stages.

The dispatcher scans expired `PUBLISHING` leases first, then due `PENDING` and eligible Emulator
`PUBLISHED` rows by due time up to the batch limit. Each scan uses the corresponding partial index
predicate and orders by due time, creation time and ID. PostgreSQL time controls
eligibility, leases, retries and publication timestamps. The row locks use
`FOR UPDATE SKIP LOCKED` and are released before contacting Redis. Success
and failure updates require the same lease token that was issued at claim.
A lease lost before publication is skipped when detected.

The local Compose broker uses Redis database 0 with AOF enabled.
Broker acceptance means the Redis publication call returned successfully. The
call says nothing about worker execution or durability across Redis failures.
The dispatcher sends only `payment_attempt_id`, as a UUID string, to
`payments.execute_payment_attempt`. Stage 2C.1-R2 registers and exercises it in the local Emulator. If the
broker accepted a message and the process died before the PostgreSQL update,
another dispatcher will publish again after lease expiry. A caught timeout can
also have accepted the message and is scheduled for retry. The Stage 2C worker
must execute idempotently using the PaymentAttempt UUID.

### Activation

The Emulator and Outbox activation flags default to off. For an isolated lab, apply migrations under the separate database DDL owner. A database administrator runs `python manage.py configure_payment_worker <runtime> <function_owner>` for an existing limited LOGIN and a dedicated NOLOGIN role. The command checks role flags, membership and ownership, grants specific table reads and column writes, and grants execution of the controlled functions. The function owner has only the privileges those functions need. The runtime cannot write the dispatch gate, account binding, first-send terms, Attempt result fields or capture observation ledger directly. Run any gate administration as the designated separate database operator.

Configure the dedicated Worker with the Runtime Role credentials as `POSTGRES_USER` and `POSTGRES_PASSWORD`, and the same role name in `PAYMENT_WORKER_DB_ROLE`. The task connection records and checks `session_user` and `current_user`. In the isolated environment, configure `PAYMENT_EMULATOR_ENABLED=1`, the loopback Emulator port and account, and `PAYMENT_OUTBOX_DISPATCH_ENABLED=1` for the Worker and Beat. Use `celery -A eventflow worker -Q payment_execution`. Beat publishes the scan to that queue every 15 seconds. Closing the PostgreSQL gate stops new authorizations while querying previously authorized attempts remains available.

| Environment variable | Default | Purpose |
| --- | ---: | --- |
| `PAYMENT_OUTBOX_BATCH_SIZE` | 10 | Total claims per scan |
| `PAYMENT_OUTBOX_LEASE_SECONDS` | 120 | Time before a publication claim can be reclaimed |
| `PAYMENT_OUTBOX_SOCKET_TIMEOUT_SECONDS` | 3 | Redis connect and socket I/O timeouts for publication |
| `PAYMENT_OUTBOX_RETRY_BASE_SECONDS` | 5 | Initial exponential retry delay before jitter |
| `PAYMENT_OUTBOX_RETRY_MAX_SECONDS` | 300 | Maximum publish retry delay |
| `PAYMENT_EXECUTION_REDELIVERY_SECONDS` | 15 | Grace after Broker acceptance |
| `PAYMENT_QUERY_RETRY_BASE_SECONDS` | 5 | Initial query backoff before jitter |
| `PAYMENT_QUERY_RETRY_MAX_SECONDS` | 300 | Maximum query delay |

The dispatcher disables Kombu publish retries and bounds individual Redis
socket operations. Several socket operations or a stalled process can still
outlast a lease. The token prevents a stale dispatcher from overwriting a new
claim, while duplicate delivery remains possible. A failed publication returns
the row to `PENDING` with a uniformly randomized delay between half and all of
the capped exponential delay. It preserves any earlier `published_at` and stores
only `BROKER_UNAVAILABLE`, `PUBLISH_TIMEOUT` or `PUBLISH_ERROR` as its error
summary. A crash or database update failure leaves a recoverable expired lease.
For the Emulator, a `PUBLISHED` row is eligible again once the publication grace and any query due time have passed and neither the execution nor reconciliation lease is active. A scanner claims the same row with a new publish token. Redis and Worker restarts can produce duplicate signals, which do not create payment attempts or Outbox rows. When a process exits after claim, the next eligible delivery uses a new token. Broker retry counters and in-memory timers are unnecessary for database rediscovery.

A request timeout persists UNKNOWN and sets `next_reconcile_at` using the database clock and capped exponential backoff with jitter. Once an attempt has a first-send marker, subsequent execution only queries the recorded merchant account and original attempt UUID. Temporary query failures and ordinary NOT_FOUND never mark FAILED. A verified capture appends an immutable `PaymentCaptureObservation` for the original attempt and account. An eligible Worker with the current token can mark the attempt PENDING for M2. Repeating the query is idempotent. No Order or Reservation is changed by this handoff. The current query holder can reuse a matching verified observation already committed by a late worker, so a new Provider response is not required for that handoff.

PostgreSQL issues lease tokens through a controlled entry point. Rerun `configure_payment_worker` after migration 0008 to remove obsolete Runtime lease-column grants and install the new function grants. A configured worker refuses to run with direct PaymentAttempt write privileges. The original attempt can be closed as LOCAL_NOT_SENT_DEADLINE after its order or reservation deadline, provided the holder has a valid execution lease and no committed send marker or provider payment ID exists. A previously authorized attempt stays in the query path. Where inventory expiry has already placed the order in RECONCILING, closure can finish the order as EXPIRED once its entire reservation has no non-failed attempts. This path leaves Reservation and Redis state intact.

For R2.1, apply migration 0009 in the isolated database and rerun the same permission command before starting the dedicated payment worker. The worker checks the actual role before consuming Broker messages and again at its task entry points. Startup rejects protected ownership, database and public schema creation rights, and forbidden effective table or column grants, including PUBLIC grants. Only Outbox delivery metadata may be updated directly, without grant options. The checks cover CREATE in existing application schemas and at the database level. PostgreSQL session-local TEMP can remain enabled in this lab. The controlled functions use qualified business-object names, fix pg_temp last in their search path, and require a dedicated NOLOGIN owner with an execution allowlist. The checks cover the listed payment, inventory, order and migration objects.

When the Emulator is disabled, explicitly starting a worker on the payment execution queue fails before it consumes from Redis. An already running worker on a different queue also refuses an attempt to subscribe to the payment execution queue while disabled.

The local Emulator durably records a terminal 410 for the original account and attempt UUID when there is no capture and the acceptance deadline is reached. Both the create response and a later query can return that evidence. The adapter checks the original terms and decision time. The database checks the current token, its expiry, and the absence of capture evidence before recording FAILED. A 409, an ordinary query 404, an unverifiable 410, or I/O uncertainty continues through UNKNOWN backoff. The terminal path changes only the payment attempt. This lab uses a trusted loopback-only Emulator and its local ledger. Matching the response to stored terms validates the local contract. Production endpoint authentication, provider clock tolerance and cross-system clock thresholds require separate approval and verification.

Full payment success, inventory consumption and refunds remain outside R2.1.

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
