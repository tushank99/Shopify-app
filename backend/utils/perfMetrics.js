import { performance } from "node:perf_hooks";

const MAX_SAMPLES = 5000;

export const isPerfMetricsEnabled = () =>
  String(process.env.PERF_METRICS || "").toLowerCase() === "true";

const state = {
  startedAt: Date.now(),
  cpuBaseline: process.cpuUsage(),
  cpuWallBaselineNs: process.hrtime.bigint(),
  phases: new Map(),
  counters: new Map(),
  pool: {
    attached: false,
    maxPoolSize: null,
    totalConnections: 0,
    checkedOut: 0,
    waitQueue: 0,
    peakConnections: 0,
    peakCheckedOut: 0,
    peakWaitQueue: 0,
    totalCheckouts: 0,
    checkoutFailures: 0,
  },
};

export function recordTiming(name, durationMs) {
  if (!isPerfMetricsEnabled() || !Number.isFinite(durationMs)) return;
  let bucket = state.phases.get(name);
  if (!bucket) {
    bucket = { count: 0, sum: 0, max: 0, samples: [] };
    state.phases.set(name, bucket);
  }
  bucket.count += 1;
  bucket.sum += durationMs;
  if (durationMs > bucket.max) bucket.max = durationMs;
  if (bucket.samples.length < MAX_SAMPLES) {
    bucket.samples.push(durationMs);
  } else {
    // Reservoir sampling keeps memory bounded while preserving distribution under high load.
    const idx = Math.floor(Math.random() * bucket.count);
    if (idx < MAX_SAMPLES) bucket.samples[idx] = durationMs;
  }
}

export function incrementCounter(name, delta = 1) {
  if (!isPerfMetricsEnabled()) return;
  state.counters.set(name, (state.counters.get(name) || 0) + delta);
}

export function startTimer() {
  return isPerfMetricsEnabled() ? performance.now() : 0;
}

export function endTimer(name, startMs) {
  if (!isPerfMetricsEnabled() || !startMs) return;
  recordTiming(name, performance.now() - startMs);
}

export function attachMongoPoolMetrics(client) {
  if (!isPerfMetricsEnabled() || !client || state.pool.attached) return;
  state.pool.attached = true;

  client.on("connectionPoolCreated", (ev) => {
    state.pool.maxPoolSize = ev?.options?.maxPoolSize ?? state.pool.maxPoolSize;
  });
  client.on("connectionCreated", () => {
    state.pool.totalConnections += 1;
    if (state.pool.totalConnections > state.pool.peakConnections) {
      state.pool.peakConnections = state.pool.totalConnections;
    }
  });
  client.on("connectionClosed", () => {
    state.pool.totalConnections = Math.max(0, state.pool.totalConnections - 1);
  });
  client.on("connectionCheckOutStarted", () => {
    state.pool.waitQueue += 1;
    if (state.pool.waitQueue > state.pool.peakWaitQueue) {
      state.pool.peakWaitQueue = state.pool.waitQueue;
    }
  });
  client.on("connectionCheckedOut", () => {
    state.pool.waitQueue = Math.max(0, state.pool.waitQueue - 1);
    state.pool.checkedOut += 1;
    state.pool.totalCheckouts += 1;
    if (state.pool.checkedOut > state.pool.peakCheckedOut) {
      state.pool.peakCheckedOut = state.pool.checkedOut;
    }
  });
  client.on("connectionCheckOutFailed", () => {
    state.pool.waitQueue = Math.max(0, state.pool.waitQueue - 1);
    state.pool.checkoutFailures += 1;
  });
  client.on("connectionCheckedIn", () => {
    state.pool.checkedOut = Math.max(0, state.pool.checkedOut - 1);
  });
}

function summarizePhase(bucket) {
  const sorted = [...bucket.samples].sort((a, b) => a - b);
  const pct = (p) => {
    if (sorted.length === 0) return 0;
    const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
    return Number(sorted[idx].toFixed(2));
  };
  return {
    count: bucket.count,
    avg_ms: Number((bucket.sum / bucket.count).toFixed(2)),
    p50_ms: pct(50),
    p95_ms: pct(95),
    p99_ms: pct(99),
    max_ms: Number(bucket.max.toFixed(2)),
  };
}

export function getPerfSnapshot() {
  const nowNs = process.hrtime.bigint();
  const elapsedUs = Number(nowNs - state.cpuWallBaselineNs) / 1000;
  const cpuDelta = process.cpuUsage(state.cpuBaseline);
  const cpuPct = elapsedUs > 0 ? Number((((cpuDelta.user + cpuDelta.system) / elapsedUs) * 100).toFixed(1)) : 0;
  const mem = process.memoryUsage();

  const phases = {};
  for (const [name, bucket] of state.phases.entries()) {
    phases[name] = summarizePhase(bucket);
  }
  const counters = Object.fromEntries(state.counters.entries());

  return {
    windowMs: Date.now() - state.startedAt,
    process: {
      cpuPct,
      rssMb: Number((mem.rss / (1024 * 1024)).toFixed(1)),
      heapUsedMb: Number((mem.heapUsed / (1024 * 1024)).toFixed(1)),
    },
    mongoPool: { ...state.pool },
    counters,
    phases,
  };
}

export function resetPerfMetrics() {
  state.startedAt = Date.now();
  state.cpuBaseline = process.cpuUsage();
  state.cpuWallBaselineNs = process.hrtime.bigint();
  state.phases.clear();
  state.counters.clear();
  state.pool.peakConnections = state.pool.totalConnections;
  state.pool.peakCheckedOut = state.pool.checkedOut;
  state.pool.peakWaitQueue = state.pool.waitQueue;
  state.pool.totalCheckouts = 0;
  state.pool.checkoutFailures = 0;
}
