import { randomUUID } from 'node:crypto';
import redisClient from '../config/redis.js';
import { startTimer, endTimer, incrementCounter } from '../utils/perfMetrics.js';
export const rateLimiter = (maxRequests, windowSeconds) => {
  return async (req, res, next) => {
    
    let identifier = '';
    let namespace = '';

    if (req.user && req.user._id) {
      identifier = req.user._id.toString();
      namespace = 'user';
    } else {
      identifier = req.ip || 'anonymous';
      namespace = 'ip';
    }

    const normalizedRoute = req.baseUrl + req.path;
    const redisKey = `ratelimit:${namespace}:${identifier}:${normalizedRoute}`;

    const now = Date.now();
    const clearBefore = now - (windowSeconds * 1000);
    // Unique member prevents same-millisecond concurrent requests from overwriting each other in the ZSET.
    const member = `${now}:${randomUUID()}`;

    //  Fail-Open Architecture Strategy
    // If Redis encounters a connectivity blip or timeout, we catch the exception and fall open
    try {
      const tRate = startTimer();
      //  Race Condition Mitigation: Execute commands as an Atomic Unit via Multi/Exec pipeline
      const pipeline = redisClient.multi();
      
      // Remove elements older than the current sliding window threshold
      pipeline.zremrangebyscore(redisKey, 0, clearBefore);
      // Add the current request timestamp as score with a unique member
      pipeline.zadd(redisKey, now, member);
      // Retrieve total remaining elements in the sliding window log
      pipeline.zcard(redisKey);
      // Keep the Redis memory footprint clean by resetting key TTL on every request
      pipeline.expire(redisKey, windowSeconds);

      const results = await pipeline.exec();
      endTimer('rateLimitRedis', tRate);
      const countReply = results?.[2];
      if (countReply?.[0]) {
        throw countReply[0];
      }

      const totalRequestsInWindow = countReply?.[1] ?? 0;
      const remainingRequests = Math.max(0, maxRequests - totalRequestsInWindow);

      res.setHeader('X-RateLimit-Limit', maxRequests);
      res.setHeader('X-RateLimit-Remaining', remainingRequests);

      if (totalRequestsInWindow > maxRequests) {
        incrementCounter('rateLimitBlocked429');
        res.setHeader('Retry-After', windowSeconds);
        return res.status(429).json({
          status: 'fail',
          message: 'Too many requests. High concurrency threshold exceeded. Please retry later.'
        });
      }

      incrementCounter('rateLimitAllowed');
      next();
    } catch (error) {
      incrementCounter('rateLimitFailOpen');
      // Fallback Strategy: Log infrastructure error to stdout, shield the user layout, and bypass gate
      console.error(`[RateLimiter Infrastructure Alert] Fail-Open Triggered due to Redis outage: ${error.message}`);
      next(); 
    }
  };
};