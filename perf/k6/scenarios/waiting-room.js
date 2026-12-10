import http from 'k6/http';
import { check, sleep } from 'k6';
import {
  buildOptions,
  jitteredSeconds,
  loadConfig,
  parseJsonSafe,
  wrIdempotencyKey,
} from '../config.js';
import { buildHeaders, ensureAuthenticated, validateAuthSetup } from '../helpers/auth.js';
import {
  classifyNonSuccess,
  wrAdmittedCount,
  wrEdgeRateLimitedCount,
  wrFlowSuccessRate,
  wrHeartbeatDuration,
  wrJoinDuration,
  wrJoinedCount,
  wrLeaveDuration,
  wrLeftCount,
  wrQueueFullCount,
  wrRetryable503Count,
  wrStatusDuration,
  wrUnexpectedStatusCount,
} from '../helpers/metrics.js';

/**
 * Scenario A: Waiting Room Basic Load
 *
 * Exercises the complete authenticated Waiting Room API lifecycle:
 *   1. POST /api/v1/events/<slug>/waiting-room/join/
 *   2. GET  /api/v1/events/<slug>/waiting-room/status/
 *   3. POST /api/v1/events/<slug>/waiting-room/heartbeat/ (Queue Ticket while WAITING, Bearer while ADMITTED)
 *   4. POST /api/v1/events/<slug>/waiting-room/leave/
 *
 * Does not reserve inventory, create orders, or invoke payment endpoints.
 */

const cfg = loadConfig();
export const options = buildOptions(cfg, 'waiting_room');

const errorCounters = {
  queueFull: wrQueueFullCount,
  rateLimited: wrEdgeRateLimitedCount,
  retryable503: wrRetryable503Count,
  unexpected: wrUnexpectedStatusCount,
};

export function setup() {
  validateAuthSetup(cfg);
  return { eventSlug: cfg.eventSlug };
}

export default function () {
  const auth = ensureAuthenticated(cfg);
  const base = `${cfg.baseUrl}/api/v1/events/${cfg.eventSlug}/waiting-room`;
  let ticket = null;
  let admissionToken = null;
  let state = null;
  let flowOk = false;

  try {
    // 1. Join waiting room
    const joinRes = http.post(`${base}/join/`, null, {
      timeout: cfg.httpTimeout,
      headers: buildHeaders(auth, {
        csrf: true,
        extra: { 'Idempotency-Key': wrIdempotencyKey() },
      }),
      tags: { endpoint: 'wr_join' },
    });
    wrJoinDuration.add(joinRes.timings.duration);
    const joinBody = parseJsonSafe(joinRes);

    if (joinRes.status !== 200 || !joinBody || !joinBody.queue_ticket) {
      const kind = classifyNonSuccess(joinRes, joinBody, errorCounters);
      // Expected backpressure (429 QUEUE_FULL / edge 429 / 503 cleanup) is tracked separately.
      flowOk = kind !== 'unexpected';
      sleep(jitteredSeconds(cfg.requestInterval));
      return;
    }

    wrJoinedCount.add(1);
    ticket = joinBody.queue_ticket;
    state = joinBody.status;
    if (state === 'ADMITTED') {
      admissionToken = joinBody.admission_token || null;
      wrAdmittedCount.add(1);
    }

    check(joinBody, {
      'join returns valid queue_ticket': (b) => typeof b.queue_ticket === 'string' && b.queue_ticket.length === 43,
      'join returns WAITING or ADMITTED': (b) => b.status === 'WAITING' || b.status === 'ADMITTED',
      'join WAITING includes 1-based position': (b) => b.status !== 'WAITING' || (typeof b.position === 'number' && b.position >= 1),
      'join ADMITTED includes admission_token': (b) => b.status !== 'ADMITTED' || typeof b.admission_token === 'string',
    });

    // 2. Read-only status query
    const statusRes = http.get(`${base}/status/`, {
      timeout: cfg.httpTimeout,
      headers: buildHeaders(auth, {
        extra: { 'X-Queue-Ticket': ticket },
      }),
      tags: { endpoint: 'wr_status' },
    });
    wrStatusDuration.add(statusRes.timings.duration);
    const statusBody = parseJsonSafe(statusRes);

    if (statusRes.status === 200 && statusBody) {
      state = statusBody.status;
      if (state === 'ADMITTED' && statusBody.admission_token && !admissionToken) {
        admissionToken = statusBody.admission_token;
        wrAdmittedCount.add(1);
      }
      check(statusBody, {
        'status returns recognized state': (b) => ['WAITING', 'ADMITTED', 'EXPIRED', 'LEFT'].includes(b.status),
      });
    } else {
      classifyNonSuccess(statusRes, statusBody, errorCounters);
    }

    // 3. Waiting heartbeat rounds while WAITING
    for (let round = 0; round < cfg.wrHeartbeatRounds && state === 'WAITING'; round += 1) {
      sleep(jitteredSeconds(cfg.requestInterval));
      const hbRes = http.post(`${base}/heartbeat/`, null, {
        timeout: cfg.httpTimeout,
        headers: buildHeaders(auth, {
          csrf: true,
          extra: { 'X-Queue-Ticket': ticket },
        }),
        tags: { endpoint: 'wr_waiting_heartbeat' },
      });
      wrHeartbeatDuration.add(hbRes.timings.duration);
      const hbBody = parseJsonSafe(hbRes);

      if (hbRes.status === 200 && hbBody) {
        const prev = state;
        state = hbBody.status;
        if (state === 'ADMITTED' && hbBody.admission_token) {
          admissionToken = hbBody.admission_token;
          if (prev !== 'ADMITTED') {
            wrAdmittedCount.add(1);
          }
        }
      } else {
        const kind = classifyNonSuccess(hbRes, hbBody, errorCounters);
        if (kind === 'unexpected') {
          return;
        }
      }
    }

    // 4. Active Bearer heartbeat if ADMITTED (strictly without X-Queue-Ticket)
    if (state === 'ADMITTED' && admissionToken) {
      sleep(jitteredSeconds(cfg.requestInterval));
      const activeHbRes = http.post(`${base}/heartbeat/`, null, {
        timeout: cfg.httpTimeout,
        headers: buildHeaders(auth, {
          csrf: true,
          extra: { Authorization: `Bearer ${admissionToken}` },
        }),
        tags: { endpoint: 'wr_active_heartbeat' },
      });
      wrHeartbeatDuration.add(activeHbRes.timings.duration);
      const activeHbBody = parseJsonSafe(activeHbRes);

      if (activeHbRes.status === 200 && activeHbBody) {
        state = activeHbBody.status;
        if (activeHbBody.admission_token) {
          admissionToken = activeHbBody.admission_token;
        }
        check(activeHbBody, {
          'active heartbeat keeps ADMITTED state': (b) => b.status === 'ADMITTED' && typeof b.admission_token === 'string',
        });
      } else {
        classifyNonSuccess(activeHbRes, activeHbBody, errorCounters);
      }
    }

    flowOk = true;
  } finally {
    // 5. Leave queue / release active lease cleanly
    if (ticket || admissionToken) {
      const leaveCredential =
        state === 'ADMITTED' && admissionToken
          ? { Authorization: `Bearer ${admissionToken}` }
          : { 'X-Queue-Ticket': ticket };

      const leaveRes = http.post(`${base}/leave/`, null, {
        timeout: cfg.httpTimeout,
        headers: buildHeaders(auth, {
          csrf: true,
          extra: leaveCredential,
        }),
        tags: { endpoint: 'wr_leave' },
      });
      wrLeaveDuration.add(leaveRes.timings.duration);
      const leaveBody = parseJsonSafe(leaveRes);

      if (leaveRes.status === 200 && leaveBody) {
        if (leaveBody.status === 'LEFT') {
          wrLeftCount.add(1);
        }
        check(leaveBody, {
          'leave returns LEFT or EXPIRED': (b) => b.status === 'LEFT' || b.status === 'EXPIRED',
        });
      } else {
        classifyNonSuccess(leaveRes, leaveBody, errorCounters);
      }
    }
    wrFlowSuccessRate.add(flowOk);
  }
}
