import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:5000';
const VUS = parseInt(__ENV.VUS || '50', 10);
const DURATION = __ENV.DURATION || '20s';
const SLEEP_S = parseFloat(__ENV.SLEEP_S || '0.1');
const USER_POOL_LIMIT = parseInt(__ENV.USER_POOL_LIMIT || '0', 10);
const SUMMARY_FILE = __ENV.SUMMARY_FILE || 'benchmark/k6-stage-summary.json';

const checkout201 = new Counter('checkouts_201');
const rateLimited429 = new Counter('http_429_rate_limited');
const outOfStock400 = new Counter('http_400_out_of_stock');
const unauthorized401 = new Counter('http_401_unauthorized');
const serverErr5xx = new Counter('http_5xx_errors');
const transportErr = new Counter('http_transport_errors');
const checkoutLatency = new Trend('checkout_duration', true);

const data = JSON.parse(open(__ENV.SEED_FILE || './drill_data.json'));
const users = USER_POOL_LIMIT > 0 ? data.users.slice(0, USER_POOL_LIMIT) : data.users;
if (!data?.productId || users.length === 0) {
  throw new Error('Missing seed data in benchmark/drill_data.json');
}

export const options = {
  vus: VUS,
  duration: DURATION,
  summaryTrendStats: ['avg', 'min', 'med', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const user = users[(__VU - 1) % users.length];
  const res = http.post(
    `${BASE_URL}/api/orders`,
    JSON.stringify({
      orderItems: [{ _id: data.productId, qty: 1 }],
      shippingAddress: { address: '123 Load St', city: 'Test', postalCode: '000', country: 'US' },
      paymentMethod: 'PayPal',
    }),
    {
      headers: {
        'Content-Type': 'application/json',
        Cookie: `jwt=${user.token}`,
      },
      tags: { name: 'POST /api/orders' },
      timeout: '15s',
    }
  );

  if (res.status === 0) {
    transportErr.add(1);
  } else if (res.status === 201) {
    checkout201.add(1);
    checkoutLatency.add(res.timings.duration);
  } else if (res.status === 429) {
    rateLimited429.add(1);
  } else if (res.status === 400) {
    outOfStock400.add(1);
  } else if (res.status === 401) {
    unauthorized401.add(1);
  } else if (res.status >= 500) {
    serverErr5xx.add(1);
  }

  check(res, {
    'status is 201 or 429': (r) => r.status === 201 || r.status === 429,
  });

  if (SLEEP_S > 0) sleep(SLEEP_S);
}

export function handleSummary(summary) {
  const val = (name, key) => {
    const m = summary.metrics[name];
    return m ? (m.values || m)[key] ?? 0 : 0;
  };
  const durationSec = (summary.state?.testRunDurationMs || 1) / 1000;
  const reqs = val('http_reqs', 'count');
  const ok201 = val('checkouts_201', 'count');
  const result = {
    vus: VUS,
    duration_s: Number(durationSec.toFixed(2)),
    http_reqs: reqs,
    rps: Number((reqs / durationSec).toFixed(2)),
    checkouts_201: ok201,
    checkouts_201_per_sec: Number((ok201 / durationSec).toFixed(2)),
    http_req_p50_ms: Number(val('http_req_duration', 'p(50)').toFixed(2)),
    http_req_p95_ms: Number(val('http_req_duration', 'p(95)').toFixed(2)),
    http_req_p99_ms: Number(val('http_req_duration', 'p(99)').toFixed(2)),
    checkout_201_p50_ms: Number(val('checkout_duration', 'p(50)').toFixed(2)),
    checkout_201_p95_ms: Number(val('checkout_duration', 'p(95)').toFixed(2)),
    checkout_201_p99_ms: Number(val('checkout_duration', 'p(99)').toFixed(2)),
    http_429: val('http_429_rate_limited', 'count'),
    http_400: val('http_400_out_of_stock', 'count'),
    http_401: val('http_401_unauthorized', 'count'),
    http_5xx: val('http_5xx_errors', 'count'),
    transport_errors: val('http_transport_errors', 'count'),
  };
  return {
    [SUMMARY_FILE]: JSON.stringify(result, null, 2),
    stdout: `\nstage VUs=${VUS}: rps=${result.rps} ok201/s=${result.checkouts_201_per_sec} 201_p50=${result.checkout_201_p50_ms}ms 201_p95=${result.checkout_201_p95_ms}ms 201_p99=${result.checkout_201_p99_ms}ms 429=${result.http_429} 5xx=${result.http_5xx} netErr=${result.transport_errors}\n`,
  };
}
