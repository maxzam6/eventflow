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
  admAlreadyUsedCount,
  admFlowSuccessRate,
  admIdempotencyConflictCount,
  admIdempotentReplayRate,
  admInsufficientStockCount,
  admRateLimitedCount,
  admReplayDuration,
  admReserveDuration,
  admReserveHeldCount,
  admRetryable503Count,
  admSingleUseGuardRate,
  admTimeToAdmitMs,
  admTokenIssuedCount,
  admUnexpectedStatusCount,
  classifyNonSuccess,
} from '../helpers/metrics.js';

/**
 * Scenario B: Concurrent Admission & Finite Inventory Contention
 *
 * Exercises:
 *   1. Concurrent Waiting Room join + heartbeat polling until ADMITTED
 *   2. Signed admission_token issuance & server-side verification
 *   3. POST /api/v1/events/<slug>/purchase-requests/ (finite stock reservation)
 *   4. Same Idempotency-Key replay (must return identical reservation_id / result without double debit)
 *   5. Fresh Idempotency-Key with same admission_token (must reject 409 ADMISSION_ALREADY_USED)
 *   6. POST /waiting-room/leave/ to release active lease
 *
 * Does not create orders or call any payment endpoints.
 */

const cfg = loadConfig();
export const options = buildOptions(cfg, 'admission_inventory');

const errorCounters = {
  rateLimited: admRateLimitedCount,
  retryable503: admRetryable503Count,
  unexpected: admUnexpectedStatusCount,
};

export function setup() {
  validateAuthSetup(cfg);
  if (cfg.ticketTypeId < 1 || cfg.reserveQuantity < 1) {
    throw new Error('TICKET_TYPE_ID and RESERVE_QUANTITY must be positive integers.');
  }
  return { eventSlug: cfg.eventSlug, ticketTypeId: cfg.ticketTypeId };
}

export default function () {
  const auth = ensureAuthenticated(cfg);
  const wrBase = `${cfg.baseUrl}/api/v1/events/${cfg.eventSlug}/waiting-room`;
  const reserveUrl = `${cfg.baseUrl}/api/v1/events/${cfg.eventSlug}/purchase-requests/`;

  const startedAt = Date.now();
  let ticket = null;
  let admissionToken = null;
  let state = null;
  let flowOk = false;

  try {
    // 1. Join Waiting Room
    const joinRes = http.post(`${wrBase}/join/`, null, {
      timeout: cfg.httpTimeout,
      headers: buildHeaders(auth, {
        csrf: true,
        extra: { 'Idempotency-Key': wrIdempotencyKey() },
      }),
      tags: { endpoint: 'adm_wr_join' },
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

    // 2. Poll waiting heartbeat until ADMITTED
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
        tags: { endpoint: 'adm_wr_heartbeat' },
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
      // Timed out waiting or expired before admission; not an unhandled exception.
      flowOk = state === 'WAITING' || state === 'EXPIRED';
      return;
    }

    admTokenIssuedCount.add(1);
    admTimeToAdmitMs.add(Date.now() - startedAt);

    // 3. Submit inventory purchase request (exact 2-key payload + canonical UUID Idempotency-Key)
    const requestUuid = uuidv4();
    const payload = JSON.stringify({
      ticket_type_id: cfg.ticketTypeId,
      quantity: cfg.reserveQuantity,
    });

    const reserveRes = http.post(reserveUrl, payload, {
      timeout: cfg.httpTimeout,
      headers: buildHeaders(auth, {
        csrf: true,
        json: true,
        extra: {
          Authorization: `Bearer ${admissionToken}`,
          'Idempotency-Key': requestUuid,
        },
      }),
      tags: { endpoint: 'adm_reserve' },
    });
    admReserveDuration.add(reserveRes.timings.duration);
    const reserveBody = parseJsonSafe(reserveRes);

    let consumedAdmission = false;
    let heldReservationId = null;

    if (reserveRes.status === 201 && reserveBody && reserveBody.status === 'HELD') {
      admReserveHeldCount.add(1);
      consumedAdmission = true;
      heldReservationId = reserveBody.reservation_id;
      check(reserveBody, {
        'reserve 201 returns matching request_id': (b) => b.request_id === requestUuid,
        'reserve 201 returns reservation_id': (b) => typeof b.reservation_id === 'string' && b.reservation_id.length === 36,
        'reserve 201 available is non-negative': (b) => typeof b.available === 'number' && b.available >= 0,
      });
    } else if (reserveRes.status === 409 && reserveBody) {
      if (reserveBody.code === 'INSUFFICIENT_STOCK') {
        admInsufficientStockCount.add(1);
        consumedAdmission = true;
        check(reserveBody, {
          'insufficient stock reports non-negative available': (b) =>
            typeof b.available === 'number' && b.available >= 0,
        });
      } else if (reserveBody.code === 'ADMISSION_ALREADY_USED') {
        admAlreadyUsedCount.add(1);
      } else if (reserveBody.code === 'IDEMPOTENCY_CONFLICT') {
        admIdempotencyConflictCount.add(1);
      } else {
        admUnexpectedStatusCount.add(1);
        return;
      }
    } else {
      const kind = classifyNonSuccess(reserveRes, reserveBody, errorCounters);
      flowOk = kind !== 'unexpected';
      return;
    }

    // 4. Idempotent replay verification (same Idempotency-Key + same payload)
    if (cfg.replayIdempotency && consumedAdmission) {
      const replayRes = http.post(reserveUrl, payload, {
        timeout: cfg.httpTimeout,
        headers: buildHeaders(auth, {
          csrf: true,
          json: true,
          extra: {
            Authorization: `Bearer ${admissionToken}`,
            'Idempotency-Key': requestUuid,
          },
        }),
        tags: { endpoint: 'adm_reserve_replay' },
      });
      admReplayDuration.add(replayRes.timings.duration);
      const replayBody = parseJsonSafe(replayRes);

      let replayValid = false;
      if (heldReservationId) {
        replayValid =
          replayRes.status === 201 &&
          replayBody !== null &&
          replayBody.reservation_id === heldReservationId &&
          replayBody.status === 'HELD';
      } else {
        replayValid =
          replayRes.status === 409 &&
          replayBody !== null &&
          replayBody.code === 'INSUFFICIENT_STOCK';
      }
      admIdempotentReplayRate.add(replayValid);
      check(replayRes, {
        'idempotent replay returns identical outcome': () => replayValid,
      });
    }

    // 5. Single-use admission enforcement check (new UUID with same admission_token)
    if (cfg.verifySingleUseAdmission && consumedAdmission) {
      const secondUuid = uuidv4();
      const reuseRes = http.post(reserveUrl, payload, {
        timeout: cfg.httpTimeout,
        headers: buildHeaders(auth, {
          csrf: true,
          json: true,
          extra: {
            Authorization: `Bearer ${admissionToken}`,
            'Idempotency-Key': secondUuid,
          },
        }),
        tags: { endpoint: 'adm_reserve_reuse_guard' },
      });
      const reuseBody = parseJsonSafe(reuseRes);
      const guardHeld =
        reuseRes.status === 409 &&
        reuseBody !== null &&
        reuseBody.code === 'ADMISSION_ALREADY_USED';
      if (guardHeld) {
        admAlreadyUsedCount.add(1);
      }
      admSingleUseGuardRate.add(guardHeld);
      check(reuseRes, {
        'second distinct request with same admission returns 409 ADMISSION_ALREADY_USED': () =>
          guardHeld,
      });
    }

    flowOk = true;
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
        tags: { endpoint: 'adm_wr_leave' },
      });
    }
    admFlowSuccessRate.add(flowOk);
  }
}
