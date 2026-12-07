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
