// Shared helpers for the k6 scenarios: realistic events (the same rules as
// internal/fakelogs), request headers, and a check that every accepted event
// was saved.
import http from 'k6/http';
import { check, sleep } from 'k6';

export const BASE_URL = __ENV.BASE_URL || 'http://app:8080';
export const BULK = parseInt(__ENV.BULK || '0', 10); // events per request; 0 = single endpoint

const SERVICES = [
  'payment-service', 'auth-service', 'inventory-service', 'order-service', 'shipping-service',
  'notification-service', 'search-service', 'cart-service', 'user-service', 'billing-service',
  'pricing-service', 'catalog-service', 'review-service', 'recommendation-service', 'analytics-service',
  'gateway', 'scheduler', 'fraud-service', 'email-service', 'report-service',
];
// 70% INFO, 15% DEBUG, 10% WARNING, 4% ERROR, 1% FATAL
const SEVERITY_MIX = [['INFO', 70], ['DEBUG', 15], ['WARNING', 10], ['ERROR', 4], ['FATAL', 1]];
const WORDS = ['user', 'order', 'region', 'shard', 'batch', 'token', 'session', 'account', 'invoice', 'item'];
const KEYS = ['request_id', 'user_id', 'region', 'attempt', 'duration_ms'];

const pick = (list) => list[Math.floor(Math.random() * list.length)];

function severity() {
  let n = Math.random() * 100;
  for (const [name, percent] of SEVERITY_MIX) {
    if (n < percent) return name;
    n -= percent;
  }
  return 'INFO';
}

// message is 80–300 characters, never ending in a space.
function message() {
  const target = 80 + Math.floor(Math.random() * 221);
  let s = 'processed request';
  while (s.length < target) s += ` ${pick(WORDS)}-${Math.floor(Math.random() * 100000)}`;
  s = s.slice(0, target);
  return s.endsWith(' ') ? `${s.slice(0, -1)}x` : s;
}

export function event() {
  const e = {
    service_name: pick(SERVICES),
    severity: severity(),
    message: message(),
    event_timestamp: new Date().toISOString(),
  };
  const keys = Math.floor(Math.random() * 6); // 0–5 metadata keys
  if (keys > 0) {
    e.metadata = {};
    for (const k of KEYS.slice(0, keys)) e.metadata[k] = Math.floor(Math.random() * 10000);
  }
  return e;
}

export const params = {
  headers: Object.assign(
    { 'Content-Type': 'application/json' },
    __ENV.API_KEY ? { 'X-API-Key': __ENV.API_KEY } : {},
  ),
};

// send posts one request: a single event, or BULK events to the bulk endpoint.
export function send() {
  if (BULK > 0) {
    const events = [];
    for (let i = 0; i < BULK; i++) events.push(event());
    const res = http.post(`${BASE_URL}/api/v1/logs/bulk`, JSON.stringify({ events }), params);
    check(res, { 'bulk accepted (202)': (r) => r.status === 202 });
    return res;
  }
  const res = http.post(`${BASE_URL}/api/v1/logs`, JSON.stringify(event()), params);
  check(res, { 'accepted (202)': (r) => r.status === 202 });
  return res;
}

// counters reads the server's running totals from /metrics.
export function counters() {
  const text = http.get(`${BASE_URL}/metrics`, { tags: { name: 'metrics' } }).body;
  const read = (name) => {
    const m = text.match(new RegExp(`^${name} ([0-9.e+]+)$`, 'm'));
    return m ? parseFloat(m[1]) : 0;
  };
  return {
    accepted: read('logs_accepted_total'),
    saved: read('logs_persisted_total'),
    failed: read('failed_events_total'),
    lost: read('lost_events_total'),
  };
}

// verifySaved waits up to 30 s for the server to deal with every event it
// accepted during the test, then checks none was lost. Call it in teardown
// with the counters read in setup.
export function verifySaved(before) {
  let after;
  for (let i = 0; i < 60; i++) {
    after = counters();
    if (after.saved + after.failed + after.lost - (before.saved + before.failed + before.lost) >= after.accepted - before.accepted) break;
    sleep(0.5);
  }
  const accepted = after.accepted - before.accepted;
  const saved = after.saved - before.saved;
  const failed = after.failed - before.failed;
  const lost = after.lost - before.lost;
  console.log(`server accepted ${accepted}, saved ${saved}, kept in failed-batch file ${failed}, lost ${lost}`);
  check(null, {
    'every accepted event was saved or kept': () => saved + failed === accepted,
    'no event was lost': () => lost === 0,
  });
}
