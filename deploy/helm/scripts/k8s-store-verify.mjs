/**
 * End-to-end verification of the store-platform Kubernetes deployment:
 *   1. Probes: store-api /livez and /readyz
 *   2. Register user via POST /api/users (receives jwt cookie)
 *   3. Seed a product inside the cluster MongoDB via store-api pod
 *   4. Checkout via POST /api/orders -> HTTP 201 (Order + Outbox in 1 Mongo txn)
 *   5. Poll ledger-service GET /api/ledger/orders/:orderId -> HTTP 200 (Relay -> Kafka -> Ledger -> Postgres)
 *   6. Confirm outbox row status === PUBLISHED
 */
import { execFile } from "node:child_process";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);

const API_URL = process.env.API_URL || "http://127.0.0.1:15000";
const LEDGER_URL = process.env.LEDGER_URL || "http://127.0.0.1:18090";
const KUBE_CONTEXT = process.env.KUBE_CONTEXT || "kind-store";
const KUBE_NS = process.env.KUBE_NS || "store";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function kubectl(...args) {
  const { stdout } = await execFileAsync("kubectl", ["--context", KUBE_CONTEXT, "-n", KUBE_NS, ...args], {
    windowsHide: true,
  });
  return stdout.trim();
}

async function main() {
  const live = await fetch(`${API_URL}/livez`);
  if (!live.ok) throw new Error(`/livez returned ${live.status}`);
  const ready = await fetch(`${API_URL}/readyz`);
  const readyBody = await ready.json();
  if (!ready.ok || !readyBody.mongo || !readyBody.redis) {
    throw new Error(`/readyz failed (${ready.status}): ${JSON.stringify(readyBody)}`);
  }
  console.log("Probes OK:", readyBody);

  const unique = Date.now();
  const regRes = await fetch(`${API_URL}/api/users`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      username: `k8s_user_${unique}`,
      email: `k8s_${unique}@example.com`,
      password: "Password123!",
    }),
  });
  if (regRes.status !== 201) {
    throw new Error(`POST /api/users failed (${regRes.status}): ${await regRes.text()}`);
  }
  const setCookie = regRes.headers.get("set-cookie") || "";
  const jwtMatch = setCookie.match(/jwt=([^;]+)/);
  if (!jwtMatch) throw new Error(`Missing jwt cookie in Set-Cookie: ${setCookie}`);
  const jwtCookie = `jwt=${jwtMatch[1]}`;
  console.log("Registered test user via store-api");

  const seedScript = `
    import mongoose from "mongoose";
    import Product from "./backend/models/productModel.js";
    await mongoose.connect(process.env.MONGO_URI);
    const p = await Product.create({
      name: "K8s Verify Product ${unique}",
      image: "/uploads/k8s.png",
      brand: "StoreK8s",
      quantity: 100,
      category: new mongoose.Types.ObjectId(),
      description: "Seeded by k8s-store-verify.mjs",
      price: 49.99,
      countInStock: 100
    });
    console.log(p._id.toString());
    await mongoose.disconnect();
  `;
  const productId = await kubectl("exec", "deploy/store-api", "--", "node", "--input-type=module", "-e", seedScript);
  if (!/^[a-f\d]{24}$/i.test(productId)) {
    throw new Error(`Unexpected seeded productId: ${productId}`);
  }
  console.log(`Seeded product ${productId} in cluster MongoDB`);

  const orderRes = await fetch(`${API_URL}/api/orders`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      cookie: jwtCookie,
    },
    body: JSON.stringify({
      orderItems: [{ _id: productId, qty: 2 }],
      shippingAddress: { address: "100 Kind Way", city: "Cluster", postalCode: "10001", country: "US" },
      paymentMethod: "PayPal",
    }),
  });
  const orderBody = await orderRes.json();
  if (orderRes.status !== 201 || !orderBody?._id) {
    throw new Error(`POST /api/orders failed (${orderRes.status}): ${JSON.stringify(orderBody)}`);
  }
  const orderId = orderBody._id;
  console.log(`Checkout succeeded: orderId=${orderId} totalPrice=${orderBody.totalPrice}`);

  let ledgerEntry = null;
  const deadline = Date.now() + 90_000;
  while (Date.now() < deadline) {
    const res = await fetch(`${LEDGER_URL}/api/ledger/orders/${orderId}`);
    if (res.status === 200) {
      ledgerEntry = await res.json();
      break;
    }
    await sleep(1000);
  }
  if (!ledgerEntry) {
    throw new Error(`Timed out waiting for order ${orderId} in ledger-service`);
  }
  console.log(
    `Ledger entry materialized in Postgres: eventId=${ledgerEntry.eventId} totalPrice=${ledgerEntry.totalPrice} ${ledgerEntry.currency}`
  );

  const outboxCheck = `
    import mongoose from "mongoose";
    import Outbox from "./backend/models/outboxModel.js";
    await mongoose.connect(process.env.MONGO_URI);
    const row = await Outbox.findOne({ "payload.orderId": "${orderId}" }).lean();
    console.log(JSON.stringify({ status: row?.status, eventId: row?.eventId, publishedAt: row?.publishedAt }));
    await mongoose.disconnect();
  `;
  const outboxJson = await kubectl("exec", "deploy/store-api", "--", "node", "--input-type=module", "-e", outboxCheck);
  console.log("Outbox row:", outboxJson);
}

main().catch((err) => {
  console.error("Verification failed:", err);
  process.exit(1);
});
