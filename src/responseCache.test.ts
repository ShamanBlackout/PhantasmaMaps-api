import test from "node:test";
import assert from "node:assert/strict";
import { SimpleCache } from "./responseCache";

test("SimpleCache evicts the oldest entry when full", () => {
  const cache = new SimpleCache<string>(2);
  cache.set("a", "1", 60_000);
  cache.set("b", "2", 60_000);
  cache.set("c", "3", 60_000);

  assert.equal(cache.size(), 2);
  assert.equal(cache.get("a"), null);
  assert.equal(cache.get("b"), "2");
  assert.equal(cache.get("c"), "3");
});

test("SimpleCache drops expired entries before evicting live ones", () => {
  const cache = new SimpleCache<string>(2);
  cache.set("live", "1", 60_000);
  cache.set("expired", "2", -1);
  cache.set("new", "3", 60_000);

  assert.equal(cache.size(), 2);
  assert.equal(cache.get("live"), "1");
  assert.equal(cache.get("new"), "3");
});

test("SimpleCache rewriting a key refreshes its eviction position", () => {
  const cache = new SimpleCache<string>(2);
  cache.set("a", "1", 60_000);
  cache.set("b", "2", 60_000);
  cache.set("a", "1b", 60_000);
  cache.set("c", "3", 60_000);

  assert.equal(cache.get("a"), "1b");
  assert.equal(cache.get("b"), null);
});

import express from "express";
import request from "supertest";
import {
  cacheMiddleware,
  getCacheStats,
  resetCacheStats,
  responseCache,
} from "./responseCache";

test("cacheMiddleware serves cached hits with ETag 304 and coalesces concurrent misses", async () => {
  responseCache.clear();
  resetCacheStats();

  let handlerCalls = 0;
  let markEntered!: () => void;
  const entered = new Promise<void>((resolve) => {
    markEntered = resolve;
  });
  let releaseHandler!: () => void;
  const gate = new Promise<void>((resolve) => {
    releaseHandler = resolve;
  });

  const app = express();
  app.get(
    "/cached",
    cacheMiddleware("test:coalesce", 60_000, { persist: false }),
    async (_req, res) => {
      handlerCalls += 1;
      markEntered();
      await gate;
      res.json({ data: { hello: "world" }, requestId: "req-1" });
    },
  );

  // Supertest only dispatches requests once `.then()` is invoked.
  const first = request(app)
    .get("/cached")
    .then((response) => response);
  await entered;
  const second = request(app)
    .get("/cached")
    .then((response) => response);
  await new Promise((resolve) => setTimeout(resolve, 25));
  releaseHandler();

  const [res1, res2] = await Promise.all([first, second]);
  assert.equal(res1.status, 200);
  assert.equal(res2.status, 200);
  assert.equal(handlerCalls, 1);
  assert.equal(res1.headers["x-cache"], "MISS");
  assert.equal(res2.headers["x-cache"], "COALESCED");
  assert.ok(res2.headers.etag);

  // Third request hits in-memory cache and supports 304 Not Modified via ETag.
  const res3 = await request(app)
    .get("/cached")
    .set("If-None-Match", String(res2.headers.etag));
  assert.equal(res3.status, 304);
  assert.equal(res3.headers["x-cache"], "HIT");

  const stats = getCacheStats();
  assert.equal(stats.misses, 1);
  assert.equal(stats.coalesced, 1);
  assert.equal(stats.hits, 1);
});
