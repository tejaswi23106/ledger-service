// Latency of a fresh transfer vs replaying a stored idempotent response.
//
//   k6 run -e API_KEY=sk_... -e RATE=100 bench/k6/replay.js
//
// Both scenarios run side by side; compare http_req_duration{scenario:fresh} with
// http_req_duration{scenario:replay} in the summary.
import http from 'k6/http';
import { check } from 'k6';

const BASE = __ENV.BASE_URL || 'http://localhost:8000';
const KEY = __ENV.API_KEY;
const RATE = parseInt(__ENV.RATE || '100');

export const options = {
  scenarios: {
    fresh: { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: '60s',
             preAllocatedVUs: 50, maxVUs: RATE * 4, exec: 'fresh' },
    replay: { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: '60s',
              preAllocatedVUs: 50, maxVUs: RATE * 4, exec: 'replay' },
  },
  thresholds: {  // listed so k6 prints these per-scenario lines in the summary
    'http_req_duration{scenario:fresh}': ['p(99)>=0'],
    'http_req_duration{scenario:replay}': ['p(99)>=0'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

const h = (key) => ({ headers: { 'Authorization': `Bearer ${KEY}`, 'Content-Type': 'application/json',
                                 'Idempotency-Key': key } });

export function setup() {
  const mk = (body) => http.post(`${BASE}/v1/accounts`, JSON.stringify(body), h(`acc-${Math.random()}`)).json('id');
  const funding = mk({ currency: 'INR', allow_overdraft: true });
  const a = mk({ currency: 'INR' });
  const b = mk({ currency: 'INR' });
  const body = JSON.stringify({ from_account: funding, to_account: a, amount: 1, currency: 'INR' });
  const replayKey = `replay-${Date.now()}`;
  http.post(`${BASE}/v1/transfers`, body, h(replayKey));  // the response the replay scenario will get back
  return { funding, a, b, body, replayKey };
}

export function fresh(d) {
  const r = http.post(`${BASE}/v1/transfers`, JSON.stringify({
    from_account: d.funding, to_account: d.b, amount: 1, currency: 'INR' }),
    h(`fresh-${__VU}-${__ITER}-${Date.now()}`));
  check(r, { 'created': (res) => res.status === 201 });
}

export function replay(d) {
  const r = http.post(`${BASE}/v1/transfers`, d.body, h(d.replayKey));
  check(r, { 'replayed': (res) => res.headers['Idempotent-Replayed'] === 'true' });
}
