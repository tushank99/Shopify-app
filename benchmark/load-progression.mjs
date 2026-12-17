/**
 * Controlled load progression runner: 50 -> 100 -> 250 -> 500 -> 1000 VUs
 * plus a dedicated rate-limiter verification step.
 *
 * Captures k6 percentiles (p50/p95/p99), RPS, checkouts/s, Node CPU/RAM,
 * MongoDB transaction latency & CMAP pool utilization, Redis latency,
 * Docker container CPU/RAM, outbox backlog, and ledger ingestion delta.
 */
import { execFile } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import dotenv from "dotenv";
import mongoose from "mongoose";
import Outbox from "../backend/models/outboxModel.js";

const execFileAsync = promisify(execFile);
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, "..");
dotenv.config({ path: path.join(ROOT, ".env") });

const BASE_URL = process.env.BASE_URL || "http://127.0.0.1:5000";
const LEDGER_URL = process.env.LEDGER_URL || "http://127.0.0.1:8090";
const MONGO_URI = process.env.MONGO_BENCH_URI || "mongodb://127.0.0.1:27018/shopify?directConnection=true";
const STAGES = (process.env.PROGRESSION_VUS || "50,100,250,500,1000")
  .split(",")
  .map((s) => Number.parseInt(s.trim(), 10))
  .filter((n) => n > 0);
const STAGE_DURATION = process.env.STAGE_DURATION || "15s";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function runCmd(cmd, args) {
  const { stdout } = await execFileAsync(cmd, args, {
    cwd: ROOT,
    maxBuffer: 32 * 1024 * 1024,
    windowsHide: true,
  });
  return stdout;
}

async function outboxStats() {
  const rows = await Outbox.aggregate([{ $group: { _id: "$status", n: { $sum: 1 } } }]);
  const map = { PENDING: 0, PROCESSING: 0, PUBLISHED: 0, FAILED: 0 };
  for (const r of rows) map[r._id] = r.n;
  const oldest = await Outbox.findOne({ status: "PENDING" }).sort({ createdAt: 1 }).select("createdAt").lean();
  return {
    ...map,
    oldestPendingAgeMs: oldest ? Date.now() - new Date(oldest.createdAt).getTime() : 0,
  };
}

async function pgLedgerCount() {
  try {
    const out = await runCmd("docker", [
      "compose",
      "-f",
      "docker-compose.infra.yml",
      "exec",
      "-T",
      "postgres",
      "psql",
      "-U",
      process.env.LEDGER_DB_USER || "ledger",
      "-d",
      "ledger_db",
      "-t",
      "-A",
      "-c",
      "SELECT count(*) FROM ledger_entry",
    ]);
    return Number.parseInt(out.trim(), 10);
  } catch {
    return null;
  }
}

async function dockerStatsSnapshot() {
  try {
    const out = await runCmd("docker", [
      "stats",
      "--no-stream",
      "--format",
      "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}",
      "shopify-infra-mongo-1",
      "shopify-infra-redis-1",
      "shopify-infra-kafka-1",
      "shopify-infra-ledger-service-1",
    ]);
    const stats = {};
    for (const line of out.trim().split(/\r?\n/)) {
      const [name, cpu, mem] = line.split("|");
      if (name) stats[name] = { cpu, mem };
    }
    return stats;
  } catch {
    return {};
  }
}

async function runStage({ label, vus, duration, sleepS = 0.1, userPoolLimit = 0 }) {
  const summaryRel = `benchmark/stage-${label}.json`;
  const summaryAbs = path.join(ROOT, summaryRel);
  if (fs.existsSync(summaryAbs)) fs.unlinkSync(summaryAbs);

  await fetch(`${BASE_URL}/api/perf/reset`, { method: "POST" });
  const outboxBefore = await outboxStats();
  const ledgerBefore = await pgLedgerCount();

  let k6ExitCode = 0;
  try {
    await runCmd("k6", [
      "run",
      "-q",
      "-e",
      `BASE_URL=${BASE_URL}`,
      "-e",
      `VUS=${vus}`,
      "-e",
      `DURATION=${duration}`,
      "-e",
      `SLEEP_S=${sleepS}`,
      "-e",
      `USER_POOL_LIMIT=${userPoolLimit}`,
      "-e",
      `SUMMARY_FILE=${summaryRel}`,
      "benchmark/k6-checkout-stage.js",
    ]);
  } catch (err) {
    k6ExitCode = err.code ?? 1;
  }

  const perfRes = await fetch(`${BASE_URL}/api/perf/snapshot`);
  const perf = await perfRes.json();
  const containers = await dockerStatsSnapshot();
  const outboxAfter = await outboxStats();

  // Wait up to 8s to observe relay/ledger catch-up lag after stage ends
  await sleep(3000);
  const outboxAfter3s = await outboxStats();
  const ledgerAfter3s = await pgLedgerCount();

  const k6 = JSON.parse(fs.readFileSync(summaryAbs, "utf8"));
  return {
    label,
    k6ExitCode,
    k6,
    perf,
    containers,
    pipeline: {
      outboxNewRows:
        outboxAfter.PENDING +
        outboxAfter.PROCESSING +
        outboxAfter.PUBLISHED +
        outboxAfter.FAILED -
        (outboxBefore.PENDING + outboxBefore.PROCESSING + outboxBefore.PUBLISHED + outboxBefore.FAILED),
      outboxPendingAtEnd: outboxAfter.PENDING,
      outboxPendingAfter3s: outboxAfter3s.PENDING,
      oldestPendingAgeMsAtEnd: outboxAfter.oldestPendingAgeMs,
      ledgerIngestedDeltaAfter3s:
        ledgerAfter3s !== null && ledgerBefore !== null ? ledgerAfter3s - ledgerBefore : null,
    },
  };
}

await mongoose.connect(MONGO_URI, { serverSelectionTimeoutMS: 10_000 });
try {
  const results = [];
  for (const vus of STAGES) {
    console.log(`\n=== Running stage VUs=${vus} (${STAGE_DURATION}) ===`);
    const r = await runStage({ label: String(vus), vus, duration: STAGE_DURATION, sleepS: 0.1 });
    results.push(r);
    console.log(
      `VUs=${vus}: rps=${r.k6.rps}, 201/s=${r.k6.checkouts_201_per_sec}, ` +
        `201_p50=${r.k6.checkout_201_p50_ms}ms, 201_p95=${r.k6.checkout_201_p95_ms}ms, 201_p99=${r.k6.checkout_201_p99_ms}ms, ` +
        `429=${r.k6.http_429}, netErr=${r.k6.transport_errors}, ` +
        `mongoTxn_p95=${r.perf.phases.orderMongoTxn?.p95_ms ?? "n/a"}ms, ` +
        `poolPeakCheckedOut=${r.perf.mongoPool.peakCheckedOut}, poolPeakWait=${r.perf.mongoPool.peakWaitQueue}, ` +
        `outboxPendingEnd=${r.pipeline.outboxPendingAtEnd}`
    );
    await sleep(3000);
  }

  console.log("\n=== Running Rate-Limiter Verification Stage (2 users, 20 VUs, 8s) ===");
  const rateLimitCheck = await runStage({
    label: "ratelimit-check",
    vus: 20,
    duration: "8s",
    sleepS: 0.02,
    userPoolLimit: 2,
  });
  console.log(
    `RateLimit Check: 201=${rateLimitCheck.k6.checkouts_201}, 429=${rateLimitCheck.k6.http_429}, ` +
      `perfAllowed=${rateLimitCheck.perf.counters.rateLimitAllowed ?? 0}, ` +
      `perfBlocked429=${rateLimitCheck.perf.counters.rateLimitBlocked429 ?? 0}`
  );

  const report = {
    timestamp: new Date().toISOString(),
    stages: results,
    rateLimitVerification: rateLimitCheck,
  };
  fs.writeFileSync(path.join(ROOT, "benchmark/load-progression-results.json"), JSON.stringify(report, null, 2));
  console.log("\nWrote benchmark/load-progression-results.json");
} finally {
  await mongoose.disconnect();
}
