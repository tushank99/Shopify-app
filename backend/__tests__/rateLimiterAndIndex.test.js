import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";

const zaddCalls = [];
let mockZcardCount = 1;
let mockExecShouldThrow = false;

vi.mock("../config/redis.js", () => {
  const multi = () => ({
    zremrangebyscore: vi.fn().mockReturnThis(),
    zadd: vi.fn((key, score, member) => {
      zaddCalls.push({ key, score, member });
    }),
    zcard: vi.fn().mockReturnThis(),
    expire: vi.fn().mockReturnThis(),
    exec: vi.fn(async () => {
      if (mockExecShouldThrow) {
        throw new Error("Redis connection lost");
      }
      return [
        [null, 0],
        [null, 1],
        [null, mockZcardCount],
        [null, 1],
      ];
    }),
  });

  const client = { multi };
  return { default: client, redisClient: client };
});

import Product from "../models/productModel.js";
import { rateLimiter } from "../middlewares/rateLimiterMiddleware.js";

describe("Product model indexes", () => {
  it("registers weighted text, category+price, and createdAt indexes before model compilation", () => {
    const indexes = Product.schema.indexes();
    const textIndex = indexes.find(([fields]) => fields.name === "text");
    expect(textIndex).toBeDefined();
    expect(textIndex[0]).toEqual({ name: "text", description: "text", brand: "text" });
    expect(textIndex[1].weights).toEqual({ name: 10, brand: 5, description: 1 });

    expect(indexes.some(([fields]) => fields.category === 1 && fields.price === 1)).toBe(true);
    expect(indexes.some(([fields]) => fields.createdAt === -1)).toBe(true);
  });
});

describe("rateLimiter sliding window", () => {
  beforeEach(() => {
    zaddCalls.length = 0;
    mockZcardCount = 1;
    mockExecShouldThrow = false;
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  function mockReqRes() {
    const req = {
      user: { _id: "65f1a2b3c4d5e6f7a8b9c0d1" },
      ip: "127.0.0.1",
      baseUrl: "/api/orders",
      path: "/",
    };
    const headers = {};
    const res = {
      statusCode: 200,
      body: null,
      setHeader: vi.fn((k, v) => {
        headers[k] = v;
      }),
      status: vi.fn(function (code) {
        this.statusCode = code;
        return this;
      }),
      json: vi.fn(function (payload) {
        this.body = payload;
        return this;
      }),
    };
    const next = vi.fn();
    return { req, res, headers, next };
  }

  it("uses unique ZSET members for concurrent requests in the same millisecond", async () => {
    vi.spyOn(Date, "now").mockReturnValue(1_700_000_000_000);
    const mw = rateLimiter(50, 10);

    const a = mockReqRes();
    const b = mockReqRes();
    await Promise.all([mw(a.req, a.res, a.next), mw(b.req, b.res, b.next)]);

    expect(zaddCalls).toHaveLength(2);
    expect(zaddCalls[0].score).toBe(1_700_000_000_000);
    expect(zaddCalls[1].score).toBe(1_700_000_000_000);
    expect(zaddCalls[0].member).not.toBe(zaddCalls[1].member);
    expect(a.next).toHaveBeenCalledOnce();
    expect(b.next).toHaveBeenCalledOnce();
  });

  it("returns 429 when sliding-window count exceeds maxRequests", async () => {
    mockZcardCount = 51;
    const mw = rateLimiter(50, 10);
    const { req, res, headers, next } = mockReqRes();

    await mw(req, res, next);

    expect(res.statusCode).toBe(429);
    expect(headers["Retry-After"]).toBe(10);
    expect(headers["X-RateLimit-Remaining"]).toBe(0);
    expect(next).not.toHaveBeenCalled();
  });

  it("fails open when Redis errors", async () => {
    mockExecShouldThrow = true;
    vi.spyOn(console, "error").mockImplementation(() => {});
    const mw = rateLimiter(50, 10);
    const { req, res, next } = mockReqRes();

    await mw(req, res, next);

    expect(next).toHaveBeenCalledOnce();
    expect(res.statusCode).toBe(200);
  });
});
