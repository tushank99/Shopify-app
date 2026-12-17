import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:5000';
const VUS = parseInt(__ENV.VUS || '50', 10);
const DURATION = __ENV.DURATION || '20s';
const SUMMARY_FILE = __ENV.SUMMARY_FILE || 'benchmark/k6-search-summary.json';

const searchLatency = new Trend('search_duration', true);
const recsLatency = new Trend('recommendations_duration', true);

let seedData = null;
try {
  seedData = JSON.parse(open(__ENV.SEED_FILE || './drill_data.json'));
} catch {
  seedData = null;
}

const KEYWORDS = ['laptop', 'wireless', 'phone', 'drill', 'headphones'];

export const options = {
  vus: VUS,
  duration: DURATION,
  thresholds: {
    http_req_failed: ['rate<0.01'],
    search_duration: ['p(95) < 300'],
  },
};

export default function () {
  const kw = KEYWORDS[(__ITER + __VU) % KEYWORDS.length];
  const searchRes = http.get(`${BASE_URL}/api/products?keyword=${kw}`, {
    tags: { name: 'GET /api/products?keyword' },
  });
  searchLatency.add(searchRes.timings.duration);
  check(searchRes, { 'search 200': (r) => r.status === 200 });

  if (seedData?.users?.length) {
    const user = seedData.users[(__VU - 1) % seedData.users.length];
    const recRes = http.get(`${BASE_URL}/api/products/recommendations`, {
      headers: { Cookie: `jwt=${user.token}` },
      tags: { name: 'GET /api/products/recommendations' },
    });
    recsLatency.add(recRes.timings.duration);
    check(recRes, { 'recommendations 200': (r) => r.status === 200 });
  }

  sleep(0.1);
}

export function handleSummary(summary) {
  const val = (name, key) => {
    const m = summary.metrics[name];
    return m ? (m.values || m)[key] ?? 0 : 0;
  };
  const result = {
    timestamp: new Date().toISOString(),
    base_url: BASE_URL,
    vus: VUS,
    duration: DURATION,
    http_reqs: val('http_reqs', 'count'),
    search_p95_ms: Number(val('search_duration', 'p(95)').toFixed(2)),
    search_avg_ms: Number(val('search_duration', 'avg').toFixed(2)),
    recommendations_p95_ms: Number(val('recommendations_duration', 'p(95)').toFixed(2)),
    recommendations_avg_ms: Number(val('recommendations_duration', 'avg').toFixed(2)),
  };
  return {
    [SUMMARY_FILE]: JSON.stringify(result, null, 2),
    stdout: `\nk6 search+cache: reqs=${result.http_reqs} search_p95=${result.search_p95_ms}ms recs_p95=${result.recommendations_p95_ms}ms\n`,
  };
}
