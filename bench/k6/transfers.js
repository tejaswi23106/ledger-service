// End-to-end load test of POST /v1/transfers at a FIXED arrival rate.
//
//   k6 run -e API_KEY=sk_... -e RATE=200 -e ACCOUNTS=50 bench/k6/transfers.js
//   k6 run -e API_KEY=sk_... -e RATE=200 -e ACCOUNTS=1  bench/k6/transfers.js   # one hot account
//
// A fixed arrival rate (constant-arrival-rate) keeps sending requests on schedule even when the
// server slows down, so queueing delay shows up in the latency numbers. A closed loop that waits
// for each response before sending the next hides it ("coordinated omission").
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://localhost:8000';
const KEY = __ENV.API_KEY;
const RATE = parseInt(__ENV.RATE || '100');
const ACCOUNTS = parseInt(__ENV.ACCOUNTS || '50');
const DURATION = __ENV.DURATION || '60s';

const refused = new Counter('transfers_refused');

export const options = {
  scenarios: {
    transfers: {
      executor: 'constant-arrival-rate',
      rate: RATE, timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: Math.max(50, RATE), maxVUs: RATE * 4,
    },
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

const headers = (extra = {}) => ({ headers: Object.assign({
  'Authorization': `Bearer ${KEY}`, 'Content-Type': 'application/json' }, extra) });

function account(body) {
  const r = http.post(`${BASE}/v1/accounts`, JSON.stringify(body), headers());
  if (r.status !== 201) throw new Error(`account create failed: ${r.status} ${r.body}`);
  return r.json('id');
}

export function setup() {
  if (!KEY) throw new Error('set API_KEY (create one with: ledger create-merchant bench)');
  const funding = account({ currency: 'INR', allow_overdraft: true, name: 'k6-funding' });
  const sources = [];
  const sinks = [];
  for (let i = 0; i < ACCOUNTS; i++) {
    const a = account({ currency: 'INR', name: `k6-src-${i}` });
    const r = http.post(`${BASE}/v1/transfers`, JSON.stringify({
      from_account: funding, to_account: a, amount: 1000000000, currency: 'INR' }),
      headers({ 'Idempotency-Key': `k6-fund-${a}` }));
    if (r.status !== 201) throw new Error(`funding failed: ${r.status} ${r.body}`);
    sources.push(a);
    sinks.push(account({ currency: 'INR', name: `k6-dst-${i}` }));
  }
  return { sources, sinks };
}

export default function (data) {
  const i = Math.floor(Math.random() * data.sources.length);
  const j = Math.floor(Math.random() * data.sinks.length);
  const r = http.post(`${BASE}/v1/transfers`, JSON.stringify({
    from_account: data.sources[i], to_account: data.sinks[j], amount: 1, currency: 'INR' }),
    headers({ 'Idempotency-Key': `k6-${__VU}-${__ITER}-${Date.now()}` }));
  check(r, { 'created': (res) => res.status === 201 });
  if (r.status !== 201) refused.add(1);
}
