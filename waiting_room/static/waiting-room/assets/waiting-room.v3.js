"use strict";

const elements = Object.fromEntries(
  ["event", "status", "rank", "position", "expiry", "join", "leave"].map(
    id => [id, document.getElementById(id)],
  ),
);
const slug = new URLSearchParams(location.search).get("event") || "";
const validEvent = /^[-\w]{1,100}$/.test(slug);
const api = "/api/v1/events/" + encodeURIComponent(slug) + "/waiting-room/";
const defaultDelay = 15;
let storageKey;
let csrfToken;
let saved = {};
let timer;
let inFlight = false;

function persist(values) {
  saved = { ...saved, ...values };
  sessionStorage.setItem(storageKey, JSON.stringify(saved));
}

function redirectToLogin() {
  const query = new URLSearchParams({ next: location.pathname + location.search });
  location.assign("/accounts/login/?" + query);
}

async function loadSession() {
  const response = await fetch("/accounts/session/", {
    credentials: "same-origin",
    cache: "no-store",
    signal: AbortSignal.timeout(9000),
  });
  if (response.status === 403) {
    redirectToLogin();
    return false;
  }
  if (!response.ok) throw new Error("Session check failed");
  const session = await response.json();
  const key = "eventflow:waiting-room:v3:" + session.user_id + ":" + slug;
  if (storageKey !== key) {
    storageKey = key;
    saved = JSON.parse(sessionStorage.getItem(key)) || {};
  }
  csrfToken = session.csrf_token;
  return true;
}

function newKey() {
  return Array.from(crypto.getRandomValues(new Uint8Array(24)), byte =>
    byte.toString(16).padStart(2, "0"),
  ).join("");
}

function schedule(action, seconds) {
  clearTimeout(timer);
  timer = setTimeout(action, Math.max(defaultDelay, seconds || 0) * 1000 + Math.random() * 5000);
}

function show(message, { canJoin = false, canLeave = false, position = null, expires = null } = {}) {
  elements.status.textContent = message;
  elements.join.hidden = !canJoin;
  elements.leave.hidden = !canLeave;
  elements.rank.hidden = position === null;
  elements.position.textContent = position ?? "";
  elements.expiry.hidden = !expires;
  elements.expiry.textContent = expires ? "准入有效期至 " + new Date(expires).toLocaleString() : "";
}

function render(data) {
  if (data.queue_ticket) persist({ ticket: data.queue_ticket });
  if (data.status === "ADMITTED") {
    persist({ admissionToken: data.admission_token, terminal: false });
    show("已获得准入。", { canLeave: true, expires: data.expires_at });
  } else if (data.status === "WAITING") {
    persist({ admissionToken: null, terminal: false });
    show("正在排队。保留此标签页即可继续等待。", { canLeave: true, position: data.position });
    schedule(() => request("heartbeat"), data.retry_after);
  } else {
    persist({ admissionToken: null, terminal: data.status });
    show(data.status === "LEFT" ? "你已离开等候室。" : "本次排队或准入已过期。", { canJoin: true });
  }
}

async function request(operation) {
  if (inFlight) return;
  clearTimeout(timer);
  inFlight = true;
  elements.join.disabled = elements.leave.disabled = true;
  try {
    if (!csrfToken) {
      const previousKey = storageKey;
      if (!await loadSession()) return;
      if (previousKey !== storageKey) operation = "resume";
    }
    if (operation === "resume") {
      if (saved.terminal) {
        render({ status: saved.terminal });
        return;
      }
      operation = saved.ticket ? "heartbeat" : "join";
    }
    const headers = { "X-CSRFToken": csrfToken };
    if (operation === "join") {
      if (!saved.key) persist({ key: newKey() });
      headers["Idempotency-Key"] = saved.key;
    } else {
      headers["X-Queue-Ticket"] = saved.ticket;
    }
    const response = await fetch(api + operation + "/", {
      method: "POST",
      credentials: "same-origin",
      headers,
      cache: "no-store",
      signal: AbortSignal.timeout(9000),
    });
    const data = await response.json().catch(() => ({}));
    if (response.ok) {
      render(data);
    } else if (response.status === 403 && data.code === "LOGIN_REQUIRED") {
      redirectToLogin();
    } else if (response.status === 403) {
      csrfToken = null;
      show("正在更新登录状态，稍后重试。", { canLeave: Boolean(saved.ticket) });
      schedule(() => request(operation));
    } else if (response.status === 404) {
      show("此活动的等候室尚未开放。");
    } else if (response.status === 429 || response.status >= 500) {
      show(operation === "leave" ? "暂时无法确认退出，请重试。" : "等候室繁忙，稍后会自动重试。",
        { canLeave: Boolean(saved.ticket) });
      if (operation !== "leave") {
        schedule(() => request(operation), data.retry_after || Number(response.headers.get("Retry-After")));
      }
    } else {
      show("当前会话无法使用。请重新加入。", { canJoin: true });
      persist({ terminal: "EXPIRED" });
    }
  } catch {
    show(operation === "leave" ? "网络未连接，请重试退出。" : "网络未连接，稍后会自动重试。",
      { canLeave: Boolean(saved.ticket) });
    if (operation !== "leave") schedule(() => request(operation));
  } finally {
    inFlight = false;
    elements.join.disabled = elements.leave.disabled = false;
  }
}

elements.join.addEventListener("click", () => {
  persist({ key: newKey(), ticket: null, admissionToken: null, terminal: false });
  show("正在加入队列。");
  request("join");
});
elements.leave.addEventListener("click", () => request("leave"));

if (!validEvent) {
  show("请从活动链接进入等候室。");
} else {
  elements.event.textContent = slug;
  elements.event.hidden = false;
  request("resume");
}
