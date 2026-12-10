import http from 'k6/http';
import { check, sleep } from 'k6';
import {
  buildOptions,
  jitteredSeconds,
  loadConfig,
  parseJsonSafe,
  uuidv4,
  wrIdempotencyKey,
} from '../config.js';
import { buildHeaders, ensureAuthenticated, validateAuthSetup } from '../helpers/auth.js';
import {
  admInsufficientStockCount,
  classifyNonSuccess,
  ordCancelConvergenceMs,
  ordCancelConvergedRate,
  ordCancelDenied409Count,
  ordCancelDuration,
  ordCancelSuccessRate,
  ordCancelTimeoutCount,
  ordCancelUnexpectedTerminalCount,
  ordCancelledAfter202Count,
  ordCancelledCount,
  ordCancelledImmediateCount,
  ordCreateDuration,
  ordCreatedCount,
  ordDetailDuration,
  ordExpiredAfter202Count,
  ordExpiredConflictCount,
  ordFlowSuccessRate,
  ordListDuration,
  ordPurchaseCreateDuration,
  ordPurchaseCreatedCount,
  ordRateLimitedCount,
  ordRetryable503Count,
  ordTransitionPendingCount,
  ordUnexpectedStatusCount,
} from '../helpers/metrics.js';

/**
 * Scenario C: Order Business Lifecycle (Strictly Without Payment)
 *
 * Exercises the verified HTTP order flow end-to-end without invoking any payment path:
 *   1. Waiting Room join -> heartbeat until ADMITTED (admission_token)
 *   2. POST /api/v1/events/<slug>/purchase-requests/                  (inventory hold -> reservation_id)
 *   3. POST /api/v1/reservations/<reservation_id>/purchase-requests/  (locked quote -> request_id)
 *   4. POST /api/v1/purchase-requests/<request_id>/orders/            (create order -> order_id)
 *   5. GET  /api/v1/orders/<order_id>/ & GET /api/v1/orders/          (order status & list query)
 *   6. POST /api/v1/orders/<order_id>/cancel/                         (cancel order & release hold)
 *      - 200 CANCELLED:                verify final state via GET /api/v1/orders/<order_id>/
 *      - 202 ORDER_TRANSITION_PENDING: bounded polling on GET /api/v1/orders/<order_id>/ until
 *                                      terminal state or CANCEL_POLL_MAX_ATTEMPTS / CANCEL_POLL_TIMEOUT_MS;
 *                                      timeouts record unconverged failure (never counted as success)
 *      - 409 ORDER_EXPIRED / denials:  classified separately by actual API `code`
 *   7. POST /api/v1/events/<slug>/waiting-room/leave/                 (release active lease)
 *
 * IMPORTANT: Configure server TICKET_PRICE_CURRENCY equal to TARGET_CURRENCY (e.g. USD)
 * so quote locking stays local and never makes outbound exchange-rate network calls.
 */

const cfg = loadConfig();
export const options = buildOptions(cfg, 'orders_lifecycle');

const errorCounters = {
  rateLimited: ordRateLimitedCount,
  retryable503: ordRetryable503Count,
  unexpected: ordUnexpectedStatusCount,
};

// Known business denial codes emitted by orders/views.py CancelOrderView on HTTP 409.
const KNOWN_CANCEL_DENIAL_CODES = new Set([
  'ORDER_CANCELLATION_CONFLICT',
  'ORDER_CANCELLATION_REJECTED',
  'ORDER_RECONCILING',
  'ORDER_PAYMENT_ATTEMPT_EXISTS',
  'ORDER_ALREADY_PAID',
  'ORDER_SUPERSEDED',
  'ORDER_NOT_CANCELLABLE',
]);

export function setup() {
  validateAuthSetup(cfg);
  if (cfg.ticketTypeId < 1 || cfg.reserveQuantity < 1) {
    throw new Error('TICKET_TYPE_ID and RESERVE_QUANTITY must be positive integers.');
  }
  if (cfg.cancelPollMaxAttempts < 1 || cfg.cancelPollTimeoutMs < 100) {
    throw new Error('CANCEL_POLL_MAX_ATTEMPTS >= 1 and CANCEL_POLL_TIMEOUT_MS >= 100 are required.');
  }
  return {
    eventSlug: cfg.eventSlug,
    ticketTypeId: cfg.ticketTypeId,
    targetCurrency: cfg.targetCurrency,
  };
}

function queryOrderDetail(auth, orderId, endpointTag) {
  const res = http.get(`${cfg.baseUrl}/api/v1/orders/${orderId}/`, {
    timeout: cfg.httpTimeout,
    headers: buildHeaders(auth),
    tags: { endpoint: endpointTag },
  });
  ordDetailDuration.add(res.timings.duration);
  return { res, body: parseJsonSafe(res) };
}

/**
 * Performs bounded polling after HTTP 202 ORDER_TRANSITION_PENDING until the order reaches
 * a terminal state or the attempt / wall-clock timeout budget is exhausted.
 *
 * Returns true ONLY if the order converges to CANCELLED within bounds.
 */
function pollPendingCancellation(auth, orderId) {
  const startedAt = Date.now();
  const deadline = startedAt + cfg.cancelPollTimeoutMs;

  for (let attempt = 0; attempt < cfg.cancelPollMaxAttempts; attempt += 1) {
    const remainingMs = deadline - Date.now();
    if (remainingMs <= 0) {
      break;
    }
    sleep(Math.min(cfg.cancelPollInterval, remainingMs / 1000));

    const { res, body } = queryOrderDetail(auth, orderId, 'ord_cancel_poll');
    if (res.status === 200 && body && typeof body.status === 'string') {
      if (body.status === 'CANCELLED') {
        ordCancelConvergenceMs.add(Date.now() - startedAt);
        ordCancelledAfter202Count.add(1);
        ordCancelledCount.add(1);
        ordCancelSuccessRate.add(true);
        ordCancelConvergedRate.add(true);
        check(body, {
          'polled 202 order converged to CANCELLED': (b) => b.order_id === orderId && b.status === 'CANCELLED',
        });
        return true;
      }
      if (body.status === 'EXPIRED') {
        ordCancelConvergenceMs.add(Date.now() - startedAt);
        ordExpiredAfter202Count.add(1);
        ordCancelSuccessRate.add(false);
        ordCancelConvergedRate.add(true);
        check(body, {
          'polled 202 order reached terminal EXPIRED': (b) => b.order_id === orderId && b.status === 'EXPIRED',
        });
        return false;
      }
      if (body.status === 'PENDING_PAYMENT') {
        // Still transitioning; continue within bounded poll budget.
        continue;
      }
      // Unexpected terminal/intermediate state (e.g. RECONCILING, PAID, SUPERSEDED) in a no-payment test.
      ordCancelConvergenceMs.add(Date.now() - startedAt);
      ordCancelUnexpectedTerminalCount.add(1);
      ordCancelSuccessRate.add(false);
      ordCancelConvergedRate.add(false);
      return false;
    }

    const kind = classifyNonSuccess(res, body, errorCounters);
    if (kind === 'unexpected') {
      ordCancelSuccessRate.add(false);
      ordCancelConvergedRate.add(false);
      return false;
    }
  }

  // Timeout: transition did not converge within bounded poll window -> MUST NOT count as success.
  ordCancelTimeoutCount.add(1);
  ordCancelSuccessRate.add(false);
  ordCancelConvergedRate.add(false);
  check(null, {
    '202 cancellation converged before timeout': () => false,
  });
  return false;
}

export default function () {
  const auth = ensureAuthenticated(cfg);
  const wrBase = `${cfg.baseUrl}/api/v1/events/${cfg.eventSlug}/waiting-room`;
  let ticket = null;
  let admissionToken = null;
  let state = null;
  let flowOk = false;

  try {
    // 1. Obtain Waiting Room admission
    const joinRes = http.post(`${wrBase}/join/`, null, {
      timeout: cfg.httpTimeout,
      headers: buildHeaders(auth, {
        csrf: true,
        extra: { 'Idempotency-Key': wrIdempotencyKey() },
      }),
      tags: { endpoint: 'ord_wr_join' },
    });
    const joinBody = parseJsonSafe(joinRes);

    if (joinRes.status !== 200 || !joinBody || !joinBody.queue_ticket) {
      const kind = classifyNonSuccess(joinRes, joinBody, errorCounters);
      flowOk = kind !== 'unexpected';
      sleep(jitteredSeconds(cfg.requestInterval));
      return;
    }

    ticket = joinBody.queue_ticket;
    state = joinBody.status;
    admissionToken = joinBody.admission_token || null;

    for (
      let attempt = 0;
      attempt < cfg.admissionPollMaxAttempts && state === 'WAITING';
      attempt += 1
    ) {
      sleep(jitteredSeconds(cfg.requestInterval));
      const hbRes = http.post(`${wrBase}/heartbeat/`, null, {
        timeout: cfg.httpTimeout,
        headers: buildHeaders(auth, {
          csrf: true,
          extra: { 'X-Queue-Ticket': ticket },
        }),
        tags: { endpoint: 'ord_wr_heartbeat' },
      });
      const hbBody = parseJsonSafe(hbRes);
      if (hbRes.status === 200 && hbBody) {
        state = hbBody.status;
        if (state === 'ADMITTED' && hbBody.admission_token) {
          admissionToken = hbBody.admission_token;
        }
      } else {
        const kind = classifyNonSuccess(hbRes, hbBody, errorCounters);
        if (kind === 'unexpected') {
          return;
        }
      }
    }

    if (state !== 'ADMITTED' || !admissionToken) {
      flowOk = state === 'WAITING' || state === 'EXPIRED';
      return;
    }

    // 2. Reserve inventory
    const reserveRes = http.post(
      `${cfg.baseUrl}/api/v1/events/${cfg.eventSlug}/purchase-requests/`,
      JSON.stringify({
        ticket_type_id: cfg.ticketTypeId,
        quantity: cfg.reserveQuantity,
      }),
      {
        timeout: cfg.httpTimeout,
        headers: buildHeaders(auth, {
          csrf: true,
          json: true,
          extra: {
            Authorization: `Bearer ${admissionToken}`,
            'Idempotency-Key': uuidv4(),
          },
        }),
        tags: { endpoint: 'ord_reserve' },
      }
    );
    const reserveBody = parseJsonSafe(reserveRes);

    if (reserveRes.status === 409 && reserveBody && reserveBody.code === 'INSUFFICIENT_STOCK') {
      admInsufficientStockCount.add(1);
      flowOk = true;
      return;
    }
    if (reserveRes.status !== 201 || !reserveBody || !reserveBody.reservation_id) {
      const kind = classifyNonSuccess(reserveRes, reserveBody, errorCounters);
      flowOk = kind !== 'unexpected';
      return;
    }

    const reservationId = reserveBody.reservation_id;

    // 3. Create initial PurchaseRequest (locks price quote in target_currency)
    const purchaseRes = http.post(
      `${cfg.baseUrl}/api/v1/reservations/${reservationId}/purchase-requests/`,
      JSON.stringify({ target_currency: cfg.targetCurrency }),
      {
        timeout: cfg.httpTimeout,
        headers: buildHeaders(auth, {
          csrf: true,
          json: true,
          extra: { 'Idempotency-Key': uuidv4() },
        }),
        tags: { endpoint: 'ord_purchase_create' },
      }
    );
    ordPurchaseCreateDuration.add(purchaseRes.timings.duration);
    const purchaseBody = parseJsonSafe(purchaseRes);

    if (purchaseRes.status !== 201 || !purchaseBody || !purchaseBody.request_id) {
      const kind = classifyNonSuccess(purchaseRes, purchaseBody, errorCounters);
      flowOk = kind !== 'unexpected';
      return;
    }
    ordPurchaseCreatedCount.add(1);
    const purchaseRequestId = purchaseBody.request_id;

    // 4. Create Order (requires exact empty JSON object body "{}")
    const orderRes = http.post(
      `${cfg.baseUrl}/api/v1/purchase-requests/${purchaseRequestId}/orders/`,
      JSON.stringify({}),
      {
        timeout: cfg.httpTimeout,
        headers: buildHeaders(auth, {
          csrf: true,
          json: true,
          extra: { 'Idempotency-Key': uuidv4() },
        }),
        tags: { endpoint: 'ord_create' },
      }
    );
    ordCreateDuration.add(orderRes.timings.duration);
    const orderBody = parseJsonSafe(orderRes);

    if (orderRes.status !== 201 || !orderBody || !orderBody.order_id) {
      const kind = classifyNonSuccess(orderRes, orderBody, errorCounters);
      flowOk = kind !== 'unexpected';
      return;
    }
    ordCreatedCount.add(1);
    const orderId = orderBody.order_id;

    check(orderBody, {
      'created order starts in PENDING_PAYMENT': (b) => b.status === 'PENDING_PAYMENT',
      'created order matches reservation_id': (b) => b.reservation_id === reservationId,
    });

    // 5. Query order detail & paginated order list
    const { res: detailRes, body: detailBody } = queryOrderDetail(auth, orderId, 'ord_detail');
    check(detailRes, {
      'order detail returns 200 with matching order_id': (r) =>
        r.status === 200 && detailBody !== null && detailBody.order_id === orderId,
    });

    const listRes = http.get(`${cfg.baseUrl}/api/v1/orders/?limit=20&offset=0`, {
      timeout: cfg.httpTimeout,
      headers: buildHeaders(auth),
      tags: { endpoint: 'ord_list' },
    });
    ordListDuration.add(listRes.timings.duration);
    const listBody = parseJsonSafe(listRes);
    check(listRes, {
      'order list returns 200 with results array': (r) =>
        r.status === 200 && listBody !== null && Array.isArray(listBody.results),
    });

    // 6. Cancel order (requires exact empty JSON object body "{}" with application/json)
    const cancelRes = http.post(
      `${cfg.baseUrl}/api/v1/orders/${orderId}/cancel/`,
      JSON.stringify({}),
      {
        timeout: cfg.httpTimeout,
        headers: buildHeaders(auth, {
          csrf: true,
          json: true,
        }),
        tags: { endpoint: 'ord_cancel' },
      }
    );
    ordCancelDuration.add(cancelRes.timings.duration);
    const cancelBody = parseJsonSafe(cancelRes);

    if (cancelRes.status === 200 && cancelBody && cancelBody.code === 'CANCELLED') {
      const immediateShapeOk = Boolean(cancelBody.order && cancelBody.order.status === 'CANCELLED');
      check(cancelBody, {
        'cancel 200 marks order CANCELLED': () => immediateShapeOk,
      });

      // Verify persisted terminal state via GET /api/v1/orders/<order_id>/
      const { res: postCancelRes, body: postCancelBody } = queryOrderDetail(
        auth,
        orderId,
        'ord_detail_after_cancel'
      );
      const confirmed =
        immediateShapeOk &&
        postCancelRes.status === 200 &&
        postCancelBody !== null &&
        postCancelBody.order_id === orderId &&
        postCancelBody.status === 'CANCELLED';
      check(postCancelRes, {
        'post-cancel order detail confirms CANCELLED': () => confirmed,
      });
      if (confirmed) {
        ordCancelledImmediateCount.add(1);
        ordCancelledCount.add(1);
      } else {
        ordCancelUnexpectedTerminalCount.add(1);
      }
      ordCancelSuccessRate.add(confirmed);
      ordCancelConvergedRate.add(confirmed);
      flowOk = confirmed;
    } else if (
      cancelRes.status === 202 &&
      cancelBody &&
      cancelBody.code === 'ORDER_TRANSITION_PENDING'
    ) {
      // Do NOT mark success on 202; run bounded status polling to verify convergence.
      ordTransitionPendingCount.add(1);
      flowOk = pollPendingCancellation(auth, orderId);
    } else if (cancelRes.status === 409 && cancelBody && typeof cancelBody.code === 'string') {
      if (cancelBody.code === 'ORDER_EXPIRED') {
        ordExpiredConflictCount.add(1);
        ordCancelSuccessRate.add(false);
        ordCancelConvergedRate.add(true);
        flowOk = false;
      } else if (KNOWN_CANCEL_DENIAL_CODES.has(cancelBody.code)) {
        ordCancelDenied409Count.add(1);
        ordCancelSuccessRate.add(false);
        ordCancelConvergedRate.add(false);
        flowOk = false;
      } else {
        ordUnexpectedStatusCount.add(1);
        ordCancelSuccessRate.add(false);
        ordCancelConvergedRate.add(false);
        flowOk = false;
      }
    } else {
      classifyNonSuccess(cancelRes, cancelBody, errorCounters);
      ordCancelSuccessRate.add(false);
      ordCancelConvergedRate.add(false);
      flowOk = false;
    }
  } finally {
    if (ticket || admissionToken) {
      const leaveCredential =
        state === 'ADMITTED' && admissionToken
          ? { Authorization: `Bearer ${admissionToken}` }
          : { 'X-Queue-Ticket': ticket };

      http.post(`${wrBase}/leave/`, null, {
        timeout: cfg.httpTimeout,
        headers: buildHeaders(auth, {
          csrf: true,
          extra: leaveCredential,
        }),
        tags: { endpoint: 'ord_wr_leave' },
      });
    }
    ordFlowSuccessRate.add(flowOk);
  }
}
