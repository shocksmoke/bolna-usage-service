// Mixed concurrent write + read load against the seeded dataset.
//
//   docker compose --profile tools run --rm k6 run /bench/k6/load.js
//   (env: WRITE_RPS, BATCH, READ_RPS, DURATION, TENANTS, NAME)
//
// Tenants are picked with the same skew the seeder uses (tenant 1 is the biggest), so
// hot tenants are hit far more often, the way a real customer mix behaves.
import http from 'k6/http';
import { check } from 'k6';

const BASE = __ENV.BASE_URL || 'http://localhost:8000';
const TENANTS = parseInt(__ENV.TENANTS || '5000');
const WRITE_RPS = parseInt(__ENV.WRITE_RPS || '200');
const BATCH = parseInt(__ENV.BATCH || '100');
const READ_RPS = parseInt(__ENV.READ_RPS || '300');
const DURATION = __ENV.DURATION || '60s';
const NAME = __ENV.NAME || 'mixed';

const TYPES = ['call.started', 'call.duration_ms', 'stt.audio_ms', 'tts.characters',
  'llm.input_tokens', 'llm.output_tokens', 'telephony.minutes', 'api.request'];

const scenarios = {};
if (WRITE_RPS > 0) {
  scenarios.writes = {
    executor: 'constant-arrival-rate', exec: 'write', rate: WRITE_RPS, timeUnit: '1s',
    duration: DURATION, preAllocatedVUs: 100, maxVUs: 1000,
  };
}
if (READ_RPS > 0) {
  scenarios.reads = {
    executor: 'constant-arrival-rate', exec: 'read', rate: READ_RPS, timeUnit: '1s',
    duration: DURATION, preAllocatedVUs: 100, maxVUs: 1000,
  };
}

export const options = {
  scenarios,
  discardResponseBodies: false,
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    'http_req_failed': ['rate<0.001'],
    'http_req_duration{name:ingest}': ['p(99)<500'],
    'http_req_duration{name:usage_30d_daily}': ['p(99)<300'],
    'http_req_duration{name:usage_24h_hourly}': ['p(99)<300'],
    'http_req_duration{name:summary_month}': ['p(99)<300'],
    'http_req_duration{name:events_page}': ['p(99)<300'],
  },
};

function tenant() {
  return 1 + Math.floor(TENANTS * Math.pow(Math.random(), 3));
}

// Cheap unique v4-shaped ids: a random per-VU prefix plus a counter. The regex-based
// generator cost ~3 CPU cores at 20k events/s and starved the API and DB of CPU
// (k6 runs on the same machine).
function hex(n, len) { return n.toString(16).padStart(len, '0'); }
const VU_PREFIX = `${hex(Math.floor(Math.random() * 2 ** 32), 8)}-${hex(Math.floor(Math.random() * 65536), 4)}-4${hex(Math.floor(Math.random() * 4096), 3)}-8${hex(Math.floor(Math.random() * 4096), 3)}-`;
let counter = Math.floor(Math.random() * 2 ** 40);
function uuid() {
  counter += 1;
  return VU_PREFIX + hex(counter % 2 ** 48, 12);
}

function headers(t) {
  return { 'X-API-Key': `demo-key-${t}`, 'Content-Type': 'application/json' };
}

export function write() {
  const t = tenant();
  const now = Date.now();
  const events = [];
  for (let i = 0; i < BATCH; i++) {
    events.push({
      event_id: uuid(),
      event_type: TYPES[Math.floor(Math.random() * TYPES.length)],
      quantity: 1 + Math.floor(Math.random() * 5000),
      // mostly "now", some late arrivals up to 2 days old
      occurred_at: new Date(now - (Math.random() < 0.9 ? Math.random() * 60e3 : Math.random() * 172800e3)).toISOString(),
      properties: Math.random() < 0.2 ? { agent_id: `agt_${Math.floor(Math.random() * 500)}` } : null,
    });
  }
  const r = http.post(`${BASE}/v1/events`, JSON.stringify({ events }), { headers: headers(t), tags: { name: 'ingest' } });
  check(r, { 'ingest 202': (x) => x.status === 202 });
}

const DAY = 86400e3;
function iso(ms) { return new Date(ms).toISOString(); }

export function read() {
  const t = tenant();
  const now = Date.now();
  const p = Math.random();
  let r;
  if (p < 0.4) {
    r = http.get(`${BASE}/v1/usage?granularity=day&start=${iso(now - 30 * DAY)}&end=${iso(now)}`,
      { headers: headers(t), tags: { name: 'usage_30d_daily' } });
  } else if (p < 0.6) {
    r = http.get(`${BASE}/v1/usage?granularity=hour&start=${iso(now - DAY)}&end=${iso(now)}`,
      { headers: headers(t), tags: { name: 'usage_24h_hourly' } });
  } else if (p < 0.8) {
    r = http.get(`${BASE}/v1/usage/summary?start=${iso(now - 31 * DAY)}&end=${iso(now)}`,
      { headers: headers(t), tags: { name: 'summary_month' } });
  } else {
    r = http.get(`${BASE}/v1/events?limit=100&start=${iso(now - 7 * DAY)}&end=${iso(now)}`,
      { headers: headers(t), tags: { name: 'events_page' } });
  }
  check(r, { 'read 200': (x) => x.status === 200 });
}

export function handleSummary(data) {
  const m = data.metrics;
  const out = { name: NAME, config: { WRITE_RPS, BATCH, READ_RPS, DURATION }, endpoints: {} };
  for (const key of Object.keys(m)) {
    const match = key.match(/^http_req_duration\{name:(.+)\}$/);
    if (match) out.endpoints[match[1]] = m[key].values;
  }
  out.http_reqs_per_s = m.http_reqs.values.rate;
  out.failed_rate = m.http_req_failed.values.rate;
  out.dropped_iterations = m.dropped_iterations ? m.dropped_iterations.values.count : 0;
  const lines = [`== ${NAME}: ${out.http_reqs_per_s.toFixed(0)} req/s, failed ${(out.failed_rate * 100).toFixed(3)}%, dropped ${out.dropped_iterations}`];
  for (const [k, v] of Object.entries(out.endpoints)) {
    lines.push(`${k.padEnd(18)} p50 ${v['p(50)'].toFixed(1)}ms  p95 ${v['p(95)'].toFixed(1)}ms  p99 ${v['p(99)'].toFixed(1)}ms  max ${v.max.toFixed(1)}ms`);
  }
  return {
    stdout: lines.join('\n') + '\n',
    [`/bench/results/${NAME}.json`]: JSON.stringify(out, null, 2),
  };
}
