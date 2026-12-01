import type { Request, Response } from "express";
import { apiConfig } from "./phantasma.config";
import { getCachedApiResponse, setCachedApiResponse } from "./database";
import { createEtagFromData, createEtagFromSerializedJson } from "./http/responses";

interface CacheEntry<T> {
  value: T;
  expiresAt: number;
}

export interface CachedHttpEntry {
  payloadJson: string;
  etag: string;
}

const EXPIRED_SWEEP_INTERVAL_MS = 60_000;

/**
 * In-memory TTL cache bounded by entry count. When full, expired entries are
 * dropped first, then the oldest-written entry is evicted.
 */
export class SimpleCache<T> {
  private cache = new Map<string, CacheEntry<T>>();

  private sweepTimer: NodeJS.Timeout | null = null;

  constructor(private readonly maxEntries: number) {}

  set(key: string, value: T, ttlMs: number): void {
    // Re-insert so Map iteration order tracks write recency.
    this.cache.delete(key);

    if (this.cache.size >= this.maxEntries) {
      this.sweepExpired();
    }

    while (this.cache.size >= this.maxEntries) {
      const oldestKey = this.cache.keys().next().value;
      if (oldestKey === undefined) {
        break;
      }
      this.cache.delete(oldestKey);
    }

    this.cache.set(key, {
      value,
      expiresAt: Date.now() + ttlMs,
    });
    this.ensureSweepTimer();
  }

  get(key: string): T | null {
    const entry = this.cache.get(key);

    if (!entry) {
      return null;
    }

    if (Date.now() > entry.expiresAt) {
      this.cache.delete(key);
      return null;
    }

    return entry.value;
  }

  sweepExpired(now = Date.now()): void {
    for (const [key, entry] of this.cache) {
      if (now > entry.expiresAt) {
        this.cache.delete(key);
      }
    }
  }

  size(): number {
    return this.cache.size;
  }

  clear(): void {
    this.cache.clear();
  }

  private ensureSweepTimer(): void {
    if (this.sweepTimer) {
      return;
    }

    this.sweepTimer = setInterval(
      () => this.sweepExpired(),
      EXPIRED_SWEEP_INTERVAL_MS,
    );
    this.sweepTimer.unref();
  }
}

/**
 * Caches serialized JSON responses alongside precomputed ETags with TTL expiry.
 */
export const responseCache = new SimpleCache<CachedHttpEntry>(
  apiConfig.responseCacheMaxEntries,
);

const inFlightRequests = new Map<string, Promise<CachedHttpEntry | null>>();

const cacheStats = {
  hits: 0,
  misses: 0,
  stale: 0,
  coalesced: 0,
};

export function getCacheStats() {
  return {
    hits: cacheStats.hits,
    misses: cacheStats.misses,
    stale: cacheStats.stale,
    coalesced: cacheStats.coalesced,
    entries: responseCache.size(),
    inFlight: inFlightRequests.size,
  };
}

export function resetCacheStats(): void {
  cacheStats.hits = 0;
  cacheStats.misses = 0;
  cacheStats.stale = 0;
  cacheStats.coalesced = 0;
}

function toCachedEntry(payloadJson: string): CachedHttpEntry {
  let etag: string;
  try {
    const parsed = JSON.parse(payloadJson) as { data?: unknown };
    etag =
      parsed && typeof parsed === "object" && "data" in parsed
        ? createEtagFromData(parsed.data)
        : createEtagFromSerializedJson(payloadJson);
  } catch {
    etag = createEtagFromSerializedJson(payloadJson);
  }
  return { payloadJson, etag };
}

function sendCachedEntry(
  request: Request,
  response: Response,
  entry: CachedHttpEntry,
  cacheHeader: string,
): void {
  response.setHeader("X-Cache", cacheHeader);
  response.setHeader("Cache-Control", "public, max-age=0, must-revalidate");
  response.setHeader("ETag", entry.etag);

  if (request.headers["if-none-match"] === entry.etag) {
    response.status(304).end();
    return;
  }

  response.type("application/json").send(entry.payloadJson);
}

/**
 * Middleware to serve cached responses with ETag/304 support, singleflight
 * coalescing for concurrent cache misses, and stale-while-revalidate.
 */
export function cacheMiddleware(
  cacheKey: string,
  ttlMs: number,
  options?: { persist?: boolean },
): (request: any, response: Response, next: () => void) => Promise<void> {
  const persist = options?.persist ?? true;
  return async (request, response, next) => {
    const inMemoryCached = responseCache.get(cacheKey);
    if (inMemoryCached) {
      cacheStats.hits += 1;
      sendCachedEntry(request, response, inMemoryCached, "HIT");
      return;
    }

    const existingFlight = inFlightRequests.get(cacheKey);
    if (existingFlight) {
      const coalesced = await existingFlight;
      if (coalesced) {
        cacheStats.coalesced += 1;
        sendCachedEntry(request, response, coalesced, "COALESCED");
        return;
      }
    }

    // Register the flight synchronously before any await so concurrent misses coalesce.
    let resolveFlight!: (entry: CachedHttpEntry | null) => void;
    let flightSettled = false;
    const settleFlight = (entry: CachedHttpEntry | null) => {
      if (flightSettled) return;
      flightSettled = true;
      inFlightRequests.delete(cacheKey);
      resolveFlight(entry);
    };

    const flightPromise = new Promise<CachedHttpEntry | null>((resolve) => {
      resolveFlight = resolve;
    });
    inFlightRequests.set(cacheKey, flightPromise);

    response.on("close", () => settleFlight(null));
    response.on("finish", () => settleFlight(null));

    let databaseCached: string | null = null;
    let databaseLookupStatus: "hit" | "miss" | "stale" = "miss";
    if (persist) {
      try {
        const lookup = await getCachedApiResponse(cacheKey);
        databaseLookupStatus = lookup.status;
        databaseCached = lookup.payload;
      } catch {
        databaseCached = null;
        databaseLookupStatus = "miss";
      }
    }

    if (databaseLookupStatus === "hit" && databaseCached) {
      const entry = toCachedEntry(databaseCached);
      responseCache.set(cacheKey, entry, ttlMs);
      cacheStats.hits += 1;
      settleFlight(entry);
      sendCachedEntry(request, response, entry, "HIT");
      return;
    }

    if (
      databaseLookupStatus === "stale" &&
      databaseCached &&
      apiConfig.cacheServeStale
    ) {
      const staleEntry = toCachedEntry(databaseCached);
      const staleTtlMs = Math.max(1_000, Math.min(5_000, ttlMs));
      responseCache.set(cacheKey, staleEntry, staleTtlMs);
      cacheStats.stale += 1;
      settleFlight(staleEntry);
      sendCachedEntry(request, response, staleEntry, "STALE");
      return;
    }

    cacheStats.misses += 1;

    const originalJson = response.json.bind(response);
    response.json = function (data: any) {
      let cachedEntry: CachedHttpEntry | null = null;
      try {
        if (response.statusCode >= 200 && response.statusCode < 300) {
          const payloadJson = JSON.stringify(data);
          const etag =
            data && typeof data === "object" && "data" in data
              ? createEtagFromData((data as { data: unknown }).data)
              : createEtagFromSerializedJson(payloadJson);
          cachedEntry = { payloadJson, etag };
          responseCache.set(cacheKey, cachedEntry, ttlMs);
          if (persist) {
            void setCachedApiResponse(cacheKey, payloadJson, ttlMs).catch(
              () => {
                // Ignore persistent cache errors; API response should still succeed.
              },
            );
          }
        }
      } catch {
        cachedEntry = null;
      } finally {
        settleFlight(cachedEntry);
      }

      return originalJson(data);
    };

    response.setHeader(
      "X-Cache",
      databaseLookupStatus === "stale" ? "STALE-MISS" : "MISS",
    );
    next();
  };
}
