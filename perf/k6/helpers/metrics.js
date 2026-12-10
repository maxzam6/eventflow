import { Counter, Rate, Trend } from 'k6/metrics';

/**
 * Custom business metrics kept strictly separate from k6 built-in HTTP metrics
 * (http_req_duration, http_reqs, http_req_failed, etc.).
 */

// --- Scenario A: Waiting Room ---
export const wrJoinDuration = new Trend('ef_wr_join_duration_ms', true);
export const wrStatusDuration = new Trend('ef_wr_status_duration_ms', true);
export const wrHeartbeatDuration = new Trend('ef_wr_heartbeat_duration_ms', true);
export const wrLeaveDuration = new Trend('ef_wr_leave_duration_ms', true);

export const wrJoinedCount = new Counter('ef_wr_joined_total');
export const wrAdmittedCount = new Counter('ef_wr_admitted_total');
export const wrLeftCount = new Counter('ef_wr_left_total');
export const wrQueueFullCount = new Counter('ef_wr_queue_full_429_total');
export const wrEdgeRateLimitedCount = new Counter('ef_wr_edge_429_total');
export const wrRetryable503Count = new Counter('ef_wr_retryable_503_total');
export const wrUnexpectedStatusCount = new Counter('ef_wr_unexpected_status_total');
export const wrFlowSuccessRate = new Rate('ef_wr_flow_success_rate');

// --- Scenario B: Concurrent Admission & Finite Inventory ---
export const admTimeToAdmitMs = new Trend('ef_adm_time_to_admit_ms', true);
export const admReserveDuration = new Trend('ef_adm_reserve_duration_ms', true);
export const admReplayDuration = new Trend('ef_adm_replay_duration_ms', true);

export const admTokenIssuedCount = new Counter('ef_adm_token_issued_total');
export const admReserveHeldCount = new Counter('ef_adm_reserve_held_total');
export const admInsufficientStockCount = new Counter('ef_adm_insufficient_stock_409_total');
export const admAlreadyUsedCount = new Counter('ef_adm_already_used_409_total');
export const admIdempotencyConflictCount = new Counter('ef_adm_idempotency_conflict_409_total');
export const admRateLimitedCount = new Counter('ef_adm_rate_limited_429_total');
export const admRetryable503Count = new Counter('ef_adm_retryable_503_total');
export const admUnexpectedStatusCount = new Counter('ef_adm_unexpected_status_total');
export const admIdempotentReplayRate = new Rate('ef_adm_idempotent_replay_ok_rate');
export const admSingleUseGuardRate = new Rate('ef_adm_single_use_enforced_rate');
export const admFlowSuccessRate = new Rate('ef_adm_flow_success_rate');

// --- Scenario C: Order Lifecycle (No Payment) ---
export const ordPurchaseCreateDuration = new Trend('ef_ord_purchase_create_duration_ms', true);
export const ordCreateDuration = new Trend('ef_ord_create_duration_ms', true);
export const ordDetailDuration = new Trend('ef_ord_detail_duration_ms', true);
export const ordListDuration = new Trend('ef_ord_list_duration_ms', true);
export const ordCancelDuration = new Trend('ef_ord_cancel_duration_ms', true);
export const ordCancelConvergenceMs = new Trend('ef_ord_cancel_convergence_ms', true);

export const ordPurchaseCreatedCount = new Counter('ef_ord_purchase_created_total');
export const ordCreatedCount = new Counter('ef_ord_created_total');
export const ordCancelledImmediateCount = new Counter('ef_ord_cancelled_immediate_200_total');
export const ordCancelledAfter202Count = new Counter('ef_ord_cancelled_after_202_total');
export const ordCancelledCount = new Counter('ef_ord_cancelled_total');
export const ordTransitionPendingCount = new Counter('ef_ord_transition_pending_202_total');
export const ordCancelTimeoutCount = new Counter('ef_ord_cancel_timeout_total');
export const ordExpiredConflictCount = new Counter('ef_ord_expired_409_total');
export const ordExpiredAfter202Count = new Counter('ef_ord_expired_after_202_total');
export const ordCancelDenied409Count = new Counter('ef_ord_cancel_denied_409_total');
export const ordCancelUnexpectedTerminalCount = new Counter('ef_ord_cancel_unexpected_terminal_total');
export const ordRateLimitedCount = new Counter('ef_ord_rate_limited_429_total');
export const ordRetryable503Count = new Counter('ef_ord_retryable_503_total');
export const ordUnexpectedStatusCount = new Counter('ef_ord_unexpected_status_total');
export const ordCancelSuccessRate = new Rate('ef_ord_cancel_success_rate');
export const ordCancelConvergedRate = new Rate('ef_ord_cancel_converged_rate');
export const ordFlowSuccessRate = new Rate('ef_ord_flow_success_rate');

/**
 * Classifies common EventFlow edge/application non-2xx statuses so business metrics
 * distinguish expected rate-limiting / retryable backpressure from real errors.
 */
export function classifyNonSuccess(res, body, counters) {
  if (res.status === 429) {
    if (body && body.code === 'QUEUE_FULL' && counters.queueFull) {
      counters.queueFull.add(1);
    } else if (counters.rateLimited) {
      counters.rateLimited.add(1);
    }
    return 'rate_limited';
  }
  if (res.status === 503) {
    if (counters.retryable503) {
      counters.retryable503.add(1);
    }
    return 'retryable_503';
  }
  if (counters.unexpected) {
    counters.unexpected.add(1);
  }
  return 'unexpected';
}
