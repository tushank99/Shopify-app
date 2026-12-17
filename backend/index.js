import path from "path";
import { fileURLToPath } from "url";
import express from "express";
import dotenv from "dotenv";
import cookieParser from "cookie-parser";
import cors from "cors";
import mongoose from "mongoose";
import connectDB from "./config/db.js";
import redisClient from "./config/redis.js";
import { isPerfMetricsEnabled, getPerfSnapshot, resetPerfMetrics } from "./utils/perfMetrics.js";
import userRoutes from "./routes/userRoutes.js";
import categoryRoutes from "./routes/categoryRoutes.js";
import productRoutes from "./routes/productRoutes.js";
import uploadRoutes from "./routes/uploadRoutes.js";
import orderRoutes from "./routes/orderRoutes.js";
import { notFound, errorHandler } from "./middlewares/errorMiddleware.js";
import "./queues/recommendationQueue.js";
import "./queues/stockDecrementQueue.js";
import "./queues/mlRecommendationQueue.js";
import queueRoutes from "./routes/queueRoutes.js";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

dotenv.config({ path: path.join(__dirname, "../.env") });

const port = process.env.PORT || 5000;

connectDB();

const app = express();
app.set('trust proxy', 1);
const allowedOrigins = [
  "http://localhost:5173",
  "http://localhost:3000",
  "https://shopify-app-zy9p.onrender.com",
  process.env.FRONTEND_URL,
].filter(Boolean);

const corsOptions = {
  origin: function (origin, callback) {
    if (!origin) return callback(null, true);
    if (allowedOrigins.includes(origin)) {
      callback(null, true);
    } else {
      callback(new Error("Not allowed by CORS")); //  Now rejects unknown origins
    }
  },
  credentials: true,
  optionsSuccessStatus: 200
};

app.use(cors(corsOptions));
app.use(express.json());
app.use(express.urlencoded({ extended: true }));
app.use(cookieParser());

app.use("/api/users", userRoutes);
app.use("/api/category", categoryRoutes);
app.use("/api/products", productRoutes);
app.use("/api/upload", uploadRoutes);
app.use("/api/orders", orderRoutes);
app.use("/api/queues", queueRoutes);

app.get("/api/config/paypal", (req, res) => {
  res.send({ clientId: process.env.PAYPAL_CLIENT_ID });
});

app.get("/api/health", (req, res) => {
  res.json({ status: "ok", message: "Server is running" });
});

if (isPerfMetricsEnabled()) {
  app.get("/api/perf/snapshot", (req, res) => {
    res.json(getPerfSnapshot());
  });
  app.post("/api/perf/reset", (req, res) => {
    resetPerfMetrics();
    res.json({ reset: true });
  });
}

let isShuttingDown = false;

app.get("/livez", (req, res) => {
  if (isShuttingDown) {
    return res.status(503).json({ status: "shutting_down" });
  }
  res.status(200).json({ status: "ok" });
});

app.get("/readyz", async (req, res) => {
  if (isShuttingDown) {
    return res.status(503).json({ status: "shutting_down", mongo: false, redis: false });
  }
  const mongoReady = mongoose.connection.readyState === 1;
  let redisReady = false;
  try {
    const pong = await Promise.race([
      redisClient.ping(),
      new Promise((_, reject) => setTimeout(() => reject(new Error("redis ping timeout")), 1500)),
    ]);
    redisReady = pong === "PONG";
  } catch {
    redisReady = false;
  }

  const ready = mongoReady && redisReady;
  res.status(ready ? 200 : 503).json({
    status: ready ? "ready" : "not_ready",
    mongo: mongoReady,
    redis: redisReady,
  });
});

app.use("/uploads", express.static(path.join(__dirname + "/uploads")));

app.use("/api", notFound);
app.use("/api", errorHandler);

if (process.env.NODE_ENV === "production") {
  const frontendPath = path.join(__dirname, "../frontend/dist");
  app.use(express.static(frontendPath));
  app.get("*", (req, res) => {
    res.sendFile(path.join(frontendPath, "index.html"));
  });
}

const server = app.listen(port, "0.0.0.0", () => {
  console.log(`Node Backend listening on 0.0.0.0:${port}`);
});

const shutdown = async (signal) => {
  if (isShuttingDown) return;
  isShuttingDown = true;
  console.log(`[api] ${signal} received; closing HTTP server`);
  const forceExit = setTimeout(() => process.exit(1), 15_000);
  forceExit.unref();
  server.close(async () => {
    await Promise.allSettled([
      redisClient.quit().catch(() => {}),
      mongoose.disconnect().catch(() => {}),
    ]);
    process.exit(0);
  });
};

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

export default app;