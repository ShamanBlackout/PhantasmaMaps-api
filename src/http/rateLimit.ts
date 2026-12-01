import type { Request, Response, NextFunction } from "express";
import { ApiError } from "./apiError";
import { handleRouteError } from "./responses";

type RateLimitBucket = {
  count: number;
  resetAt: number;
};

export interface RateLimiterOptions {
  windowMs: number;
  maxRequests: number;
  keyPrefix?: string;
  maxKeys?: number;
  skip?: (request: Request) => boolean;
}

function readClientIp(request: Request): string {
  const forwarded = request.headers["x-forwarded-for"];
  if (typeof forwarded === "string" && forwarded.trim()) {
    const first = forwarded.split(",")[0]?.trim();
    if (first) return first;
  }
  return request.ip || request.socket?.remoteAddress || "unknown";
}

/**
 * Creates a bounded in-memory fixed-window rate limiter middleware that emits
 * standard X-RateLimit-* and Retry-After headers and throws standardized 429
 * RATE_LIMITED errors via the API error envelope.
 */
export function createRateLimiter(options: RateLimiterOptions) {
  const windowMs = Math.max(1_000, Math.floor(options.windowMs));
  const maxRequests = Math.max(1, Math.floor(options.maxRequests));
  const keyPrefix = String(options.keyPrefix ?? "global");
  const maxKeys = Math.max(100, Math.floor(options.maxKeys ?? 10_000));
  const buckets = new Map<string, RateLimitBucket>();

  const sweepTimer = setInterval(() => {
    const now = Date.now();
    for (const [key, bucket] of buckets) {
      if (now >= bucket.resetAt) {
        buckets.delete(key);
      }
    }
  }, Math.min(windowMs, 60_000));
  sweepTimer.unref();

  return (request: Request, response: Response, next: NextFunction): void => {
    if (options.skip?.(request)) {
      next();
      return;
    }

    const now = Date.now();
    const key = `${keyPrefix}:${readClientIp(request)}`;
    let bucket = buckets.get(key);

    if (!bucket || now >= bucket.resetAt) {
      if (buckets.size >= maxKeys) {
        for (const [entryKey, entryBucket] of buckets) {
          if (now >= entryBucket.resetAt) {
            buckets.delete(entryKey);
          }
        }
        while (buckets.size >= maxKeys) {
          const oldestKey = buckets.keys().next().value;
          if (oldestKey === undefined) break;
          buckets.delete(oldestKey);
        }
      }

      bucket = { count: 0, resetAt: now + windowMs };
      buckets.set(key, bucket);
    }

    bucket.count += 1;
    const remaining = Math.max(0, maxRequests - bucket.count);
    const resetSeconds = Math.ceil(bucket.resetAt / 1000);

    response.setHeader("X-RateLimit-Limit", String(maxRequests));
    response.setHeader("X-RateLimit-Remaining", String(remaining));
    response.setHeader("X-RateLimit-Reset", String(resetSeconds));

    if (bucket.count > maxRequests) {
      const retryAfterMs = Math.max(1_000, bucket.resetAt - now);
      handleRouteError(
        response,
        new ApiError(
          429,
          "RATE_LIMITED",
          "Too many requests. Please slow down and try again.",
          {
            limit: maxRequests,
            windowSeconds: Math.ceil(windowMs / 1000),
          },
          retryAfterMs,
        ),
      );
      return;
    }

    next();
  };
}
