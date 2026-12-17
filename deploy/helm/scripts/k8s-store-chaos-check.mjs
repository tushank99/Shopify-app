/**
 * Verifies Kubernetes checklist items #7 and #8 on kind-store:
 *   7. Delete store-api pod -> verify replacement pod becomes Ready and /readyz returns 200
 *   8. Scale kafka to 0 -> place order via store-api (201, outbox PENDING)
 *      -> scale kafka back to 1 -> verify outbox PUBLISHED & ledger-service 200
 */
import { execFile } from "node:child_process";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);
const API_URL = process.env.API_URL || "http://127.0.0.1:15000";
const LEDGER_URL = process.env.LEDGER_URL || "http://127.0.0.1:18090";
const CTX = process.env.KUBE_CONTEXT || "kind-store";
const NS = process.env.KUBE_NS || "store";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function kubectl(...args) {
  const { stdout } = await execFileAsync("kubectl", ["--context", CTX, "-n", NS, ...args], {
    windowsHide: true,
    maxBuffer: 16 * 1024 * 1024,
  });
  return stdout.trim();
}

async function main() {
  // Check 7: Delete a pod and verify recovery
  const oldPod = await kubectl("get", "pod", "-l", "app=store-api", "-o", "jsonpath={.items[0].metadata.name}");
  console.log(`Deleting pod ${oldPod}...`);
  await kubectl("delete", "pod", oldPod, "--wait=true");
  await kubectl("rollout", "status", "deploy/store-api", "--timeout=120s");
  const newPod = await kubectl("get", "pod", "-l", "app=store-api", "-o", "jsonpath={.items[0].metadata.name}");
  const readyRes = await fetch(`${API_URL}/readyz`);
  const readyJson = await readyRes.json();
  if (!readyRes.ok || !readyJson.mongo || !readyJson.redis) {
    throw new Error(`store-api /readyz failed after pod recovery: ${JSON.stringify(readyJson)}`);
  }
  console.log(`Pod recovery OK: ${oldPod} -> ${newPod}, /readyz=${JSON.stringify(readyJson)}`);

  // Register user & seed product for Kafka outage drill
  const unique = Date.now();
  const regRes = await fetch(`${API_URL}/api/users`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      username: `chaos_${unique}`,
      email: `chaos_${unique}@example.com`,
      password: "Password123!",
    }),
  });
  if (regRes.status !== 201) throw new Error(`Register failed: ${regRes.status}`);
  const jwtMatch = (regRes.headers.get("set-cookie") || "").match(/jwt=([^;]+)/);
  if (!jwtMatch) throw new Error("Missing jwt cookie");
  const cookie = `jwt=${jwtMatch[1]}`;

  const seedScript = `
    import mongoose from "mongoose";
    import Product from "./backend/models/productModel.js";
    await mongoose.connect(process.env.MONGO_URI);
    const p = await Product.create({
      name: "K8s Chaos Product ${unique}",
      image: "/uploads/chaos.png",
      brand: "StoreK8s",
      quantity: 50,
      category: new mongoose.Types.ObjectId(),
      description: "Seeded for K8s Kafka outage recovery test",
      price: 25.00,
      countInStock: 50
    });
    console.log(p._id.toString());
    await mongoose.disconnect();
  `;
  const productId = await kubectl("exec", "deploy/store-api", "--", "node", "--input-type=module", "-e", seedScript);

  // Check 8: Stop Kafka, place order, verify 201 + PENDING, restart Kafka, verify PUBLISHED + Postgres ledger
  console.log("Scaling deploy/kafka to 0...");
  await kubectl("scale", "deploy/kafka", "--replicas=0");
  const kafkaDownDeadline = Date.now() + 60_000;
  while (Date.now() < kafkaDownDeadline) {
    const pods = await kubectl("get", "pods", "-l", "app=kafka", "--no-headers");
    if (!pods) break;
    await sleep(1000);
  }
  console.log("Kafka is down. Placing checkout order...");

  const orderRes = await fetch(`${API_URL}/api/orders`, {
    method: "POST",
    headers: { "content-type": "application/json", cookie },
    body: JSON.stringify({
      orderItems: [{ _id: productId, qty: 2 }],
      shippingAddress: { address: "1 Outage Ln", city: "Kind", postalCode: "00000", country: "US" },
      paymentMethod: "PayPal",
    }),
  });
  const orderBody = await orderRes.json();
  if (orderRes.status !== 201 || !orderBody?._id) {
    throw new Error(`Checkout failed while Kafka down (${orderRes.status}): ${JSON.stringify(orderBody)}`);
  }
  const orderId = orderBody._id;

  const outboxCheckCmd = (oid) => `
    import mongoose from "mongoose";
    import Outbox from "./backend/models/outboxModel.js";
    await mongoose.connect(process.env.MONGO_URI);
    const row = await Outbox.findOne({ "payload.orderId": "${oid}" }).lean();
    console.log(JSON.stringify({ status: row?.status, attempts: row?.attempts, eventId: row?.eventId }));
    await mongoose.disconnect();
  `;
  let midOutbox = null;
  const pendingDeadline = Date.now() + 20_000;
  while (Date.now() < pendingDeadline) {
    midOutbox = JSON.parse(
      await kubectl("exec", "deploy/store-api", "--", "node", "--input-type=module", "-e", outboxCheckCmd(orderId))
    );
    if (midOutbox.status === "PENDING") break;
    await sleep(1500);
  }
  console.log(`During Kafka outage: orderId=${orderId} HTTP=201 outbox=${JSON.stringify(midOutbox)}`);
  if (midOutbox.status !== "PENDING" || midOutbox.attempts !== 0) {
    throw new Error(`Expected PENDING with attempts=0 while Kafka down, got ${JSON.stringify(midOutbox)}`);
  }

  console.log("Scaling deploy/kafka back to 1...");
  await kubectl("scale", "deploy/kafka", "--replicas=1");
  await kubectl("rollout", "status", "deploy/kafka", "--timeout=120s");

  let ledgerEntry = null;
  const ledgerDeadline = Date.now() + 120_000;
  while (Date.now() < ledgerDeadline) {
    const lr = await fetch(`${LEDGER_URL}/api/ledger/orders/${orderId}`);
    if (lr.status === 200) {
      ledgerEntry = await lr.json();
      break;
    }
    await sleep(1500);
  }
  if (!ledgerEntry) throw new Error(`Timed out waiting for ledger entry after Kafka restart for ${orderId}`);

  const endOutbox = JSON.parse(
    await kubectl("exec", "deploy/store-api", "--", "node", "--input-type=module", "-e", outboxCheckCmd(orderId))
  );
  console.log(
    `After Kafka restart: outbox=${JSON.stringify(endOutbox)}, ledger eventId=${ledgerEntry.eventId} totalPrice=${ledgerEntry.totalPrice} ${ledgerEntry.currency}`
  );
  if (endOutbox.status !== "PUBLISHED") {
    throw new Error(`Expected PUBLISHED after Kafka restart, got ${endOutbox.status}`);
  }
}

main().catch((err) => {
  console.error("Chaos check failed:", err);
  process.exit(1);
});
