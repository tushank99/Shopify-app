/**
 * Benchmarks unindexed $regex search vs MongoDB weighted $text index search
 * on two temporary collections (cleaned up automatically in finally).
 *
 *   node benchmark/search-benchmark.mjs
 */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import dotenv from "dotenv";
import mongoose from "mongoose";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
dotenv.config({ path: path.join(__dirname, "../.env") });

const MONGO_URI = process.env.MONGO_BENCH_URI || process.env.MONGO_URI;
if (!MONGO_URI) {
  console.error("MONGO_BENCH_URI or MONGO_URI must be set");
  process.exit(1);
}

const DOC_COUNT = Number.parseInt(process.env.SEARCH_BENCH_DOCS ?? "20000", 10);
const QUERIES = Number.parseInt(process.env.SEARCH_BENCH_QUERIES ?? "60", 10);
const OUT_FILE = path.join(__dirname, "search-benchmark-results.json");

const CATEGORIES = ["Electronics", "Audio", "Wearables", "Gaming", "HomeOffice"];
const BRANDS = ["ApexTech", "NovaSound", "Lumina", "Vertex", "PulseGear"];
const KEYWORDS = ["wireless", "mechanical", "ergonomic", "noisecancel", "ultrabook", "studiopro"];

function buildDocs(count) {
  const categoryId = new mongoose.Types.ObjectId();
  const docs = [];
  for (let i = 0; i < count; i++) {
    const brand = BRANDS[i % BRANDS.length];
    const cat = CATEGORIES[i % CATEGORIES.length];
    // Realistic catalog selectivity: ~20 matching docs per search keyword out of 20,000 products.
    const isTargeted = i < KEYWORDS.length * 20;
    const kw = isTargeted ? KEYWORDS[i % KEYWORDS.length] : `sku${i}model`;
    docs.push({
      name: `${brand} ${cat} ${kw} Edition ${i}`,
      image: `/uploads/bench_${i}.png`,
      brand,
      quantity: 100,
      category: categoryId,
      description: `High performance ${kw} ${cat.toLowerCase()} hardware designed for catalog item #${i}.`,
      rating: 4.5,
      numReviews: 10,
      price: 99 + (i % 500),
      countInStock: 50,
    });
  }
  return docs;
}

function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[idx];
}

async function timeQueries(fn) {
  const latenciesMs = [];
  for (let i = 0; i < QUERIES; i++) {
    const kw = KEYWORDS[i % KEYWORDS.length];
    const t0 = performance.now();
    await fn(kw);
    latenciesMs.push(performance.now() - t0);
  }
  const sorted = [...latenciesMs].sort((a, b) => a - b);
  const avg = latenciesMs.reduce((s, v) => s + v, 0) / latenciesMs.length;
  return {
    avg_ms: Number(avg.toFixed(2)),
    p50_ms: Number(percentile(sorted, 50).toFixed(2)),
    p95_ms: Number(percentile(sorted, 95).toFixed(2)),
  };
}

await mongoose.connect(MONGO_URI, { serverSelectionTimeoutMS: 10_000 });
const db = mongoose.connection.db;
const suffix = `${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
const regexColName = `bench_regex_${suffix}`;
const textColName = `bench_text_${suffix}`;

try {
  const regexCol = db.collection(regexColName);
  const textCol = db.collection(textColName);

  const docs = buildDocs(DOC_COUNT);
  await regexCol.insertMany(docs);
  await textCol.insertMany(docs);

  await textCol.createIndex(
    { name: "text", description: "text", brand: "text" },
    { weights: { name: 10, brand: 5, description: 1 } }
  );

  // Warmup
  await regexCol.find({ name: { $regex: "wireless", $options: "i" } }).limit(50).toArray();
  await textCol.find({ $text: { $search: "wireless" } }).limit(50).toArray();

  const regexExplain = await regexCol
    .find({
      $or: [
        { name: { $regex: "wireless", $options: "i" } },
        { brand: { $regex: "wireless", $options: "i" } },
        { description: { $regex: "wireless", $options: "i" } },
      ],
    })
    .limit(50)
    .explain("executionStats");

  const textExplain = await textCol
    .find({ $text: { $search: "wireless" } }, { projection: { score: { $meta: "textScore" } } })
    .sort({ score: { $meta: "textScore" } })
    .limit(50)
    .explain("executionStats");

  const regexTiming = await timeQueries((kw) =>
    regexCol
      .find({
        $or: [
          { name: { $regex: kw, $options: "i" } },
          { brand: { $regex: kw, $options: "i" } },
          { description: { $regex: kw, $options: "i" } },
        ],
      })
      .limit(50)
      .toArray()
  );

  const textTiming = await timeQueries((kw) =>
    textCol
      .find({ $text: { $search: kw } }, { projection: { score: { $meta: "textScore" } } })
      .sort({ score: { $meta: "textScore" } })
      .limit(50)
      .toArray()
  );

  const avgReductionPct =
    regexTiming.avg_ms > 0
      ? Number((((regexTiming.avg_ms - textTiming.avg_ms) / regexTiming.avg_ms) * 100).toFixed(1))
      : 0;
  const p95ReductionPct =
    regexTiming.p95_ms > 0
      ? Number((((regexTiming.p95_ms - textTiming.p95_ms) / regexTiming.p95_ms) * 100).toFixed(1))
      : 0;

  const report = {
    timestamp: new Date().toISOString(),
    docs: DOC_COUNT,
    queries: QUERIES,
    regex: {
      ...regexTiming,
      winningPlanStage: regexExplain.queryPlanner?.winningPlan?.stage || "UNKNOWN",
      executionTimeMillis: regexExplain.executionStats?.executionTimeMillis ?? null,
      totalDocsExamined: regexExplain.executionStats?.totalDocsExamined ?? null,
    },
    weightedTextIndex: {
      ...textTiming,
      winningPlanStage: textExplain.queryPlanner?.winningPlan?.stage || "UNKNOWN",
      executionTimeMillis: textExplain.executionStats?.executionTimeMillis ?? null,
      totalDocsExamined: textExplain.executionStats?.totalDocsExamined ?? null,
    },
    avgLatencyReductionPct: avgReductionPct,
    p95LatencyReductionPct: p95ReductionPct,
  };

  fs.writeFileSync(OUT_FILE, JSON.stringify(report, null, 2));
  console.log(JSON.stringify(report, null, 2));
} finally {
  await db.collection(regexColName).drop().catch(() => {});
  await db.collection(textColName).drop().catch(() => {});
  await mongoose.disconnect();
}
