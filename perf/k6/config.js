import crypto from 'k6/crypto';

/**
 * Shared configuration and execution profiles for EventFlow k6 performance scripts.
 *
 * All sensitive values (session cookies, passwords) must be supplied externally via
 * environment variables or a gitignored sessions JSON file. Never hardcode credentials.
 *
 * NOTE: Formal SLO thresholds are intentionally omitted (TBD pending sign-off).
 */

function envStr(name, fallback) {
  const value = __ENV[name];
  return value !== undefined && value !== '' ? value : fallback;
}

function envInt(name, fallback) {
  const raw = __ENV[name];
  if (raw === undefined || raw === '') {
    return fallback;
  }
  const parsed = parseInt(raw, 10);
  if (Number.isNaN(parsed)) {
    throw new Error(`Invalid integer environment variable ${name}=${raw}`);
  }
  return parsed;
}

function envFloat(name, fallback) {
  const raw = __ENV[name];
  if (raw === undefined || raw === '') {
    return fallback;
  }
  const parsed = parseFloat(raw);
  if (Number.isNaN(parsed)) {
    throw new Error(`Invalid float environment variable ${name}=${raw}`);
  }
  return parsed;
}

function envBool(name, fallback) {
  const raw = __ENV[name];
  if (raw === undefined || raw === '') {
    return fallback;
  }
  return raw === '1' || raw.toLowerCase() === 'true';
}

function isLoopbackUrl(url) {
  return /^https?:\/\/(127\.0\.0\.1|localhost|\[::1\])(?::\d+)?(?:\/|$)/i.test(url);
}

export function loadConfig() {
  const baseUrl = envStr('BASE_URL', 'http://127.0.0.1:58080').replace(/\/+$/, '');
  const allowNonLoopback = envBool('ALLOW_NON_LOOPBACK', false);
  if (!allowNonLoopback && !isLoopbackUrl(baseUrl)) {
    throw new Error(
      `Refusing non-loopback BASE_URL (${baseUrl}) unless ALLOW_NON_LOOPBACK=1 is explicitly set.`
    );
  }

  const testMode = envStr('TEST_MODE', 'baseline').toLowerCase();
  if (testMode !== 'baseline' && testMode !== 'staged') {
    throw new Error(`Unsupported TEST_MODE="${testMode}". Expected "baseline" or "staged".`);
  }

  const authMode = envStr('AUTH_MODE', 'sessions_file').toLowerCase();
  if (authMode !== 'sessions_file' && authMode !== 'login') {
    throw new Error(`Unsupported AUTH_MODE="${authMode}". Expected "sessions_file" or "login".`);
  }

  return {
    baseUrl,
    testMode,
    vus: envInt('VUS', 10),
    duration: envStr('DURATION', '2m'),
    rampUp: envStr('RAMP_UP', '30s'),
    rampDown: envStr('RAMP_DOWN', '15s'),
    requestInterval: envFloat('REQUEST_INTERVAL', 2.0),
    testUserPrefix: envStr('TEST_USER_PREFIX', 'perf_u_'),
    testUserPassword: envStr('TEST_USER_PASSWORD', ''),
    authMode,
    sessionsFile: envStr('SESSIONS_FILE', ''),
    allowSessionReuse: envBool('ALLOW_SESSION_REUSE', false),
    eventSlug: envStr('EVENT_SLUG', 'perf-demo'),
    ticketTypeId: envInt('TICKET_TYPE_ID', 1),
    reserveQuantity: envInt('RESERVE_QUANTITY', 1),
    targetCurrency: envStr('TARGET_CURRENCY', 'USD'),
    httpTimeout: envStr('HTTP_TIMEOUT', '10s'),
    wrHeartbeatRounds: envInt('WR_HEARTBEAT_ROUNDS', 2),
    admissionPollMaxAttempts: envInt('ADMISSION_POLL_MAX_ATTEMPTS', 20),
    cancelPollMaxAttempts: envInt('CANCEL_POLL_MAX_ATTEMPTS', 10),
    cancelPollInterval: envFloat('CANCEL_POLL_INTERVAL', 1.0),
    cancelPollTimeoutMs: envInt('CANCEL_POLL_TIMEOUT_MS', 15000),
    replayIdempotency: envBool('REPLAY_IDEMPOTENCY', true),
    verifySingleUseAdmission: envBool('VERIFY_SINGLE_USE_ADMISSION', true),
    stagedTargets: [
      envInt('STAGED_TARGET_1', 10),
      envInt('STAGED_TARGET_2', 25),
      envInt('STAGED_TARGET_3', 50),
    ],
    stagedHoldDuration: envStr('STAGED_HOLD_DURATION', '1m'),
  };
}

/**
 * Returns the maximum VU count implied by the active profile so setup() can
 * validate per-VU identity isolation before traffic starts.
 */
export function maxConfiguredVus(cfg) {
  if (cfg.testMode === 'staged') {
    return Math.max(...cfg.stagedTargets, 1);
  }
  return Math.max(cfg.vus, 1);
}

/**
 * Builds k6 options for Baseline or Staged Load modes.
 * Formal SLO thresholds are intentionally left empty (TBD).
 */
export function buildOptions(cfg, scenarioName) {
  let scenario;
  if (cfg.testMode === 'staged') {
    const [t1, t2, t3] = cfg.stagedTargets;
    scenario = {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: cfg.rampUp, target: t1 },
        { duration: cfg.stagedHoldDuration, target: t1 },
        { duration: cfg.rampUp, target: t2 },
        { duration: cfg.stagedHoldDuration, target: t2 },
        { duration: cfg.rampUp, target: t3 },
        { duration: cfg.stagedHoldDuration, target: t3 },
        { duration: cfg.rampDown, target: 0 },
      ],
      gracefulRampDown: '15s',
    };
  } else {
    scenario = {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: cfg.rampUp, target: cfg.vus },
        { duration: cfg.duration, target: cfg.vus },
        { duration: cfg.rampDown, target: 0 },
      ],
      gracefulRampDown: '15s',
    };
  }

  return {
    scenarios: {
      [scenarioName]: scenario,
    },
    // Preserve each VU's authenticated Django sessionid & csrftoken cookies across iterations.
    noCookiesReset: true,
    // Formal performance SLO thresholds are TBD and must not be hardcoded prematurely.
    thresholds: {},
    summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
    tags: {
      project: 'eventflow',
      test_mode: cfg.testMode,
      scenario_name: scenarioName,
    },
  };
}

/**
 * Generates a canonical lowercase RFC-4122 UUID v4 string using k6 native crypto.
 * Matches Django/Python UUID canonical format required by inventory & purchase endpoints.
 */
export function uuidv4() {
  const bytes = new Uint8Array(crypto.randomBytes(16));
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = [];
  for (let i = 0; i < bytes.length; i += 1) {
    hex.push(bytes[i].toString(16).padStart(2, '0'));
  }
  return (
    `${hex.slice(0, 4).join('')}-` +
    `${hex.slice(4, 6).join('')}-` +
    `${hex.slice(6, 8).join('')}-` +
    `${hex.slice(8, 10).join('')}-` +
    `${hex.slice(10, 16).join('')}`
  );
}

/**
 * Generates an Idempotency-Key accepted by Waiting Room (22-128 URL-safe ASCII).
 */
export function wrIdempotencyKey() {
  return `k6_${uuidv4()}`;
}

export function parseJsonSafe(res) {
  if (!res || !res.body) {
    return null;
  }
  try {
    return res.json();
  } catch (_) {
    return null;
  }
}

export function jitteredSeconds(baseSeconds, jitterFraction = 0.2) {
  if (baseSeconds <= 0) {
    return 0;
  }
  const delta = baseSeconds * jitterFraction;
  return Math.max(0.05, baseSeconds + (Math.random() * 2 - 1) * delta);
}
