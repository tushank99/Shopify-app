import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const successRate = new Rate('successful_checkouts');
const rateLimitCounter = new Counter('http_429_rate_limited');
const outOfStockCounter = new Counter('http_400_out_of_stock');
const authErrorCounter = new Counter('http_401_unauthorized');
const serverErrorCounter = new Counter('http_500_server_error');
const checkoutLatency = new Trend('checkout_duration', true);

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:5000';
const PEAK_VUS = parseInt(__ENV.PEAK_VUS || '3000', 10);
const RAMP_VUS = parseInt(__ENV.RAMP_VUS || String(Math.min(500, PEAK_VUS)), 10);
const SUMMARY_FILE = __ENV.SUMMARY_FILE || 'benchmark/k6-final-summary.json';

const data = JSON.parse(open(__ENV.SEED_FILE || './drill_data.json'));
if (!data?.productId || !Array.isArray(data?.users) || data.users.length === 0) {
  throw new Error('Seed data missing users or productId. Run: node benchmark/drill-seed.js');
}

export const options = {
  stages: [
    { duration: __ENV.STAGE1_DURATION || '10s', target: RAMP_VUS },
    { duration: __ENV.STAGE2_DURATION || '30s', target: PEAK_VUS },
    { duration: __ENV.STAGE3_DURATION || '10s', target: 0 },
  ],
  thresholds: {
    http_500_server_error: ['count < 50'],
    http_401_unauthorized: ['count == 0'],
    checkout_duration: ['p(95) < 300'],
  },
};

export default function () {
  const user = data.users[(__VU - 1) % data.users.length];

  const headers = {
    'Content-Type': 'application/json',
    Cookie: `jwt=${user.token}`,
  };

  const payload = JSON.stringify({
    orderItems: [{ _id: data.productId, qty: 1 }],
    shippingAddress: { address: '123 Load St', city: 'Test', postalCode: '000', country: 'US' },
    paymentMethod: 'PayPal',
  });

  const checkoutRes = http.post(`${BASE_URL}/api/orders`, payload, {
    headers,
    tags: { name: 'POST /api/orders' },
  });

  if (checkoutRes.status === 201) {
    checkoutLatency.add(checkoutRes.timings.duration);
    successRate.add(1);
  } else {
    successRate.add(0);
  }

  if (checkoutRes.status === 429) rateLimitCounter.add(1);
  if (checkoutRes.status === 400) outOfStockCounter.add(1);
  if (checkoutRes.status === 401) authErrorCounter.add(1);
  if (checkoutRes.status >= 500) serverErrorCounter.add(1);

  check(checkoutRes, {
    'status is 201, 429, or 400': (r) => r.status === 201 || r.status === 429 || r.status === 400,
  });

  sleep(0.5);
}

export function handleSummary(summary) {
  const val = (name, key) => {
    const m = summary.metrics[name];
    return m ? (m.values || m)[key] ?? 0 : 0;
  };
  const result = {
    timestamp: new Date().toISOString(),
    base_url: BASE_URL,
    peak_vus: PEAK_VUS,
    http_reqs: val('http_reqs', 'count'),
    http_req_duration_p95_ms: Number(val('http_req_duration', 'p(95)').toFixed(2)),
    checkout_201_p95_ms: Number(val('checkout_duration', 'p(95)').toFixed(2)),
    checkout_201_avg_ms: Number(val('checkout_duration', 'avg').toFixed(2)),
    http_429_rate_limited: val('http_429_rate_limited', 'count'),
    http_400_out_of_stock: val('http_400_out_of_stock', 'count'),
    http_401_unauthorized: val('http_401_unauthorized', 'count'),
    http_500_server_error: val('http_500_server_error', 'count'),
  };
  return {
    [SUMMARY_FILE]: JSON.stringify(result, null, 2),
    stdout: `\nk6 checkout (${PEAK_VUS} VUs): reqs=${result.http_reqs} 201_p95=${result.checkout_201_p95_ms}ms 429=${result.http_429_rate_limited} 401=${result.http_401_unauthorized} 5xx=${result.http_500_server_error}\n`,
  };
}
