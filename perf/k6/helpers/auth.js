import http from 'k6/http';
import exec from 'k6/execution';
import { SharedArray } from 'k6/data';
import { maxConfiguredVus, parseJsonSafe } from '../config.js';

/**
 * Per-VU authentication helper matching EventFlow's Django Session + CSRF design.
 *
 * Supported AUTH_MODE values:
 *  - "sessions_file" (recommended): loads pre-seeded per-VU sessions from JSON file
 *    at SESSIONS_FILE ([{ "username", "sessionid", "csrftoken" }]). Avoids NGINX's
 *    /accounts/login/ 10r/m burst=3 per-IP rate limit under multi-VU concurrency.
 *  - "login": logs in via GET /accounts/login/ -> POST /accounts/login/ using
 *    `${TEST_USER_PREFIX}<zero-padded-vu-id>` and TEST_USER_PASSWORD from env.
 *    Suitable only for low-concurrency runs or direct-to-Django targets.
 */

const SESSIONS_PATH = __ENV.SESSIONS_FILE || '';
const preseededSessions = SESSIONS_PATH
  ? new SharedArray('eventflow_preseeded_sessions', () => {
      let raw;
      try {
        raw = open(SESSIONS_PATH);
      } catch (err) {
        throw new Error(
          `Cannot open SESSIONS_FILE="${SESSIONS_PATH}" (use an absolute path readable by k6): ${err}`
        );
      }
      const parsed = JSON.parse(raw);
      if (!Array.isArray(parsed) || parsed.length === 0) {
        throw new Error(`SESSIONS_FILE (${SESSIONS_PATH}) must contain a non-empty JSON array.`);
      }
      return parsed;
    })
  : null;

// Per-VU cached auth context (isolated per VU in k6 JS runtime).
let cachedContext = null;

/**
 * Validates authentication configuration once during setup() before traffic runs.
 */
export function validateAuthSetup(cfg) {
  const neededVus = maxConfiguredVus(cfg);
  if (cfg.authMode === 'sessions_file') {
    if (!cfg.sessionsFile || !preseededSessions) {
      throw new Error(
        'AUTH_MODE=sessions_file requires SESSIONS_FILE pointing to a pre-seeded sessions JSON file.'
      );
    }
    if (!cfg.allowSessionReuse && preseededSessions.length < neededVus) {
      throw new Error(
        `SESSIONS_FILE provides ${preseededSessions.length} unique identities, but profile requires ` +
          `up to ${neededVus} VUs. Provision >= ${neededVus} users or set ALLOW_SESSION_REUSE=1.`
      );
    }
  } else {
    if (!cfg.testUserPassword) {
      throw new Error(
        'AUTH_MODE=login requires TEST_USER_PASSWORD via environment variable (never hardcoded).'
      );
    }
  }
}

function extractCsrfFromHtml(html) {
  if (!html) {
    return '';
  }
  const match = html.match(/name="csrfmiddlewaretoken"\s+value="([^"]+)"/);
  return match ? match[1] : '';
}

function fetchSessionInfo(cfg) {
  const res = http.get(`${cfg.baseUrl}/accounts/session/`, {
    timeout: cfg.httpTimeout,
    tags: { endpoint: 'accounts_session' },
  });
  const body = parseJsonSafe(res);
  if (res.status !== 200 || !body || !body.csrf_token) {
    throw new Error(
      `Failed to verify Django session via GET /accounts/session/: status=${res.status}`
    );
  }
  return {
    userId: body.user_id,
    csrfToken: body.csrf_token,
  };
}

function initFromSessionsFile(cfg) {
  const vuIndex = exec.vu.idInTest - 1;
  const entry = preseededSessions[vuIndex % preseededSessions.length];
  if (!entry || !entry.sessionid) {
    throw new Error(`Invalid session entry at index ${vuIndex % preseededSessions.length}: missing sessionid`);
  }

  const jar = http.cookieJar();
  jar.set(cfg.baseUrl, 'sessionid', entry.sessionid, { path: '/' });
  if (entry.csrftoken) {
    jar.set(cfg.baseUrl, 'csrftoken', entry.csrftoken, { path: '/' });
  }

  // GET /accounts/session/ verifies the Django session and issues/confirms the csrftoken cookie + masked token.
  const verified = fetchSessionInfo(cfg);
  return {
    username: entry.username || `${cfg.testUserPrefix}${vuIndex + 1}`,
    userId: verified.userId,
    csrfToken: verified.csrfToken,
  };
}

function formEncode(fields) {
  return Object.entries(fields)
    .map(([key, value]) => `${encodeURIComponent(key)}=${encodeURIComponent(value)}`)
    .join('&');
}

function initViaLogin(cfg) {
  const vuId = exec.vu.idInTest;
  const username = `${cfg.testUserPrefix}${String(vuId).padStart(4, '0')}`;

  const getRes = http.get(`${cfg.baseUrl}/accounts/login/`, {
    timeout: cfg.httpTimeout,
    tags: { endpoint: 'accounts_login_get' },
  });
  if (getRes.status !== 200) {
    throw new Error(
      `GET /accounts/login/ failed for ${username}: status=${getRes.status} (check NGINX 10r/m limit)`
    );
  }
  const formCsrf = extractCsrfFromHtml(getRes.body);
  if (!formCsrf) {
    throw new Error(`Could not extract csrfmiddlewaretoken from /accounts/login/ for ${username}`);
  }

  const postRes = http.post(
    `${cfg.baseUrl}/accounts/login/`,
    formEncode({
      username,
      password: cfg.testUserPassword,
      csrfmiddlewaretoken: formCsrf,
    }),
    {
      redirects: 0,
      timeout: cfg.httpTimeout,
      headers: {
        'Content-Type': 'application/x-www-form-urlencoded',
        Referer: `${cfg.baseUrl}/accounts/login/`,
      },
      tags: { endpoint: 'accounts_login_post' },
    }
  );

  if (postRes.status !== 302) {
    throw new Error(
      `POST /accounts/login/ did not redirect (expected 302) for ${username}: status=${postRes.status}`
    );
  }

  const verified = fetchSessionInfo(cfg);
  return {
    username,
    userId: verified.userId,
    csrfToken: verified.csrfToken,
  };
}

/**
 * Ensures the current VU holds a verified Django session and masked CSRF token.
 */
export function ensureAuthenticated(cfg) {
  if (cachedContext) {
    return cachedContext;
  }
  cachedContext = cfg.authMode === 'sessions_file' ? initFromSessionsFile(cfg) : initViaLogin(cfg);
  return cachedContext;
}

/**
 * Builds request headers for authenticated POST/GET API calls.
 */
export function buildHeaders(authCtx, { csrf = false, json = false, extra = {} } = {}) {
  const headers = { ...extra };
  if (csrf) {
    headers['X-CSRFToken'] = authCtx.csrfToken;
  }
  if (json) {
    headers['Content-Type'] = 'application/json';
  }
  return headers;
}
