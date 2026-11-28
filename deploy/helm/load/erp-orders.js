// Load for the ERP order API (POST /api/orders runs the whole saga: reserve stock -> ledger event -> ship).
//
//   k6 run -e BASE_URL=http://127.0.0.1:18095 -e SCENARIO=scale  deploy/helm/load/erp-orders.js
//   k6 run -e BASE_URL=http://127.0.0.1:18095 -e SCENARIO=steady deploy/helm/load/erp-orders.js
//
// scale  : ramps up until the HorizontalPodAutoscaler adds pods, then holds.
// steady : constant moderate load, used while `helm upgrade` performs a rolling update.
// Every request must succeed (201); the thresholds fail the run on any error.
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:18095';
const SCENARIO = __ENV.SCENARIO || 'steady';
const SKU = __ENV.SKU || 'LOAD-SKU-1';

const ordersPlaced = new Counter('orders_placed');

const scenarios = {
  scale: {
    executor: 'ramping-vus',
    startVUs: 5,
    stages: [
      { duration: '30s', target: 40 },
      { duration: '150s', target: 120 },
      { duration: '30s', target: 0 },
    ],
  },
  steady: {
    executor: 'constant-vus',
    vus: Number(__ENV.VUS || 20),
    duration: __ENV.DURATION || '120s',
  },
};

export const options = {
  scenarios: { load: scenarios[SCENARIO] },
  thresholds: {
    http_req_failed: ['rate==0'],
    checks: ['rate==1'],
  },
};

const json = { headers: { 'Content-Type': 'application/json' } };

export function setup() {
  // Opening stock large enough that no order can fail for lack of it.
  const res = http.post(`${BASE_URL}/api/inventory/items`, JSON.stringify({
    sku: SKU, name: 'Load test item', unitPrice: 10.0, unitCost: 5.0,
    initialStock: 100000000, reorderPoint: 0, reorderQty: 0,
  }), json);
  if (res.status !== 201 && res.status !== 409) {
    throw new Error(`cannot create ${SKU}: ${res.status} ${res.body}`);
  }
}

function hex24() {
  let s = '';
  for (let i = 0; i < 24; i++) s += Math.floor(Math.random() * 16).toString(16);
  return s;
}

export default function () {
  const res = http.post(`${BASE_URL}/api/orders`, JSON.stringify({
    customerId: hex24(),
    lines: [{ sku: SKU, quantity: 1 }],
  }), { headers: { 'Content-Type': 'application/json', 'Idempotency-Key': hex24() } });
  const ok = check(res, { 'order created (201)': (r) => r.status === 201 });
  if (ok) ordersPlaced.add(1);
}
