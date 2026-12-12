import test from "node:test";
import assert from "node:assert/strict";
import request from "supertest";
import { createApiApp, type ApiServerDeps } from "./apiServer";
import { apiConfig } from "./phantasma.config";
import { extractOnChainTokenIcon } from "./db/rowMappers";

function noCache() {
  return (_request: unknown, _response: unknown, next: () => void) => next();
}

function createDeps(): ApiServerDeps {
  return {
    rpcClient: {
      getBlockHeight: async () => 123,
      getAccount: async () => ({ balances: [] }),
    },
    cacheMiddlewareImpl: () => noCache(),
    closeDatabasePoolImpl: async () => {},
    testDatabaseConnectionImpl: async () => {},
    getSyncStatesImpl: async () => [
      {
        tokenSymbol: "__chain__",
        lastBlockHeight: 120,
        updatedAt: new Date().toISOString(),
        metadata: null,
      },
    ],
    getBlockSyncClaimsViewImpl: async () => ({
      summary: {
        pending: 0,
        claimed: 0,
        completed: 0,
        failed: 0,
        exhausted: 0,
        retryBlocked: 0,
        nextRetryAt: null,
      },
      items: [],
    }),
    getAvailableTokensImpl: async () => ["SOUL", "KCAL"],
    getTokenMetadataImpl: async (tokenSymbol: string) => ({
      symbol: tokenSymbol,
      decimals: 8,
      currentSupplyNormalized: "1000",
    }),
    getAddressSubgraphImpl: async () => ({
      totalSupply: 1000,
      nodes: [],
      edges: [],
    }),
    getAddressConnectionsImpl: async () => [],
    getPrecomputedApiViewImpl: async () => null,
    refreshTokenPrecomputedViewsImpl: async () => {},
    findAddressPathsImpl: async () => ({
      items: [],
      totalPaths: 0,
      truncated: false,
    }),
    getTopHoldersImpl: async () => ({ items: [] }),
    getFullTokenGraphImpl: async () => ({
      totalSupply: 1000,
      nodes: [],
      edges: [],
    }),
    getTransactionsPageImpl: async () => ({
      items: [],
      total: 0,
      page: 1,
      pageSize: 50,
    }),
    getAddressActivityImpl: async () => [],
    refreshTokenAnalyticsForDateImpl: async () => {},
    getTokenDailyMetricsImpl: async () => [],
    getTokenTopMoversImpl: async () => [],
    getLabeledNodesImpl: async () => ({
      page: 1,
      pageSize: 50,
      total: 0,
      appliedFilters: {},
      items: [],
    }),
  };
}

test("GET /tokens returns envelope contract", async () => {
  const app = createApiApp(createDeps());
  const response = await request(app).get("/tokens");

  assert.equal(response.status, 200);
  assert.equal(typeof response.body?.requestId, "string");
  assert.ok(response.body?.meta);
  assert.equal(response.body?.meta?.source, "live");
  assert.deepEqual(response.body?.data?.items, ["SOUL", "KCAL"]);
});

test("GET /graph/token/:tokenSymbol rejects deprecated includeTopHolders", async () => {
  const app = createApiApp(createDeps());
  const response = await request(app).get(
    "/graph/token/SOUL?includeTopHolders=1",
  );

  assert.equal(response.status, 400);
  assert.equal(response.body?.error?.code, "INVALID_REQUEST");
  assert.equal(
    response.body?.error?.details?.deprecatedQuery,
    "includeTopHolders",
  );
  assert.equal(
    response.body?.error?.details?.replacementQuery,
    "withTopHolders",
  );
});

test("GET /graph/token/:tokenSymbol accepts withTopHolders=true", async () => {
  const app = createApiApp(createDeps());
  const response = await request(app).get(
    "/graph/token/SOUL?withTopHolders=true",
  );

  assert.equal(response.status, 200);
  assert.equal(response.body?.meta?.appliedLimits?.topHoldersLimit, 10);
  assert.equal(
    response.body?.meta?.appliedLimits?.edgeLimit,
    apiConfig.tokenGraphMaxEdges,
  );
});

test("GET /graph/token/:tokenSymbol accepts single-character symbols", async () => {
  const deps = createDeps();
  let receivedTokenSymbol = "";
  deps.getFullTokenGraphImpl = async (tokenSymbol: string) => {
    receivedTokenSymbol = tokenSymbol;
    return {
      totalSupply: 1000,
      nodes: [],
      edges: [],
    };
  };

  const app = createApiApp(deps);
  const response = await request(app).get("/graph/token/D");

  assert.equal(response.status, 200);
  assert.equal(receivedTokenSymbol, "D");
});

test("token graph edge caps reach queries and use distinct cache keys", async () => {
  const deps = createDeps();
  const cacheKeys: string[] = [];
  const limits: Array<number | undefined> = [];
  deps.cacheMiddlewareImpl = (key) => {
    cacheKeys.push(key);
    return noCache();
  };
  deps.getFullTokenGraphImpl = async (_symbol, options) => {
    limits.push(options.edgeLimit);
    return { nodes: [], edges: [] };
  };
  const app = createApiApp(deps);
  assert.equal((await request(app).get("/graph/token/SOUL?edgeLimit=2")).status, 200);
  assert.equal((await request(app).get("/graph/token/SOUL?edgeLimit=3")).status, 200);
  assert.deepEqual(limits, [2, 3]);
  assert.notEqual(cacheKeys[0], cacheKeys[1]);
  const invalid = await request(app).get(
    `/graph/token/SOUL?edgeLimit=${apiConfig.tokenGraphMaxEdges + 1}`,
  );
  assert.equal(invalid.status, 400);
  assert.equal(invalid.body.error.code, "GRAPH_EDGE_LIMIT_EXCEEDED");
});

test("degraded token graphs do not exceed the caller's small edge cap", async () => {
  const deps = createDeps();
  const limits: Array<number | undefined> = [];
  deps.getFullTokenGraphImpl = async (_symbol, options) => {
    limits.push(options.edgeLimit);
    if (limits.length === 1) throw new Error("temporary graph failure");
    return { nodes: [], edges: [] };
  };
  const result = await request(createApiApp(deps)).get("/graph/token/SOUL?edgeLimit=2");
  assert.equal(result.status, 200);
  assert.deepEqual(limits, [2, 2]);
  assert.equal(result.body.meta.appliedLimits.edgeLimit, 2);
});

test("GET /trace/paths returns the directed search result with clamped limits", async () => {
  const deps = createDeps();
  const fromAddress = "P2KSourceWallet000000000000000000000000000000";
  const toAddress = "P2KDestinationWallet0000000000000000000000000";
  const cacheKeys: string[] = [];
  const received: unknown[] = [];
  const item = {
    nodePath: [fromAddress, toAddress],
    hopCount: 1,
    totalVolume: 3,
    bottleneckVolume: 3,
    hops: [],
  };
  deps.cacheMiddlewareImpl = (key) => {
    cacheKeys.push(key);
    return noCache();
  };
  deps.findAddressPathsImpl = async (options) => {
    received.push(options);
    return { items: [item], totalPaths: 7, truncated: true };
  };

  const response = await request(createApiApp(deps)).get(
    `/trace/paths?token=SOUL&from=${fromAddress}&to=${toAddress}&maxHops=20&limit=500&stopAtTerminals=false`,
  );

  assert.equal(response.status, 200);
  assert.deepEqual(received, [
    { tokenSymbol: "SOUL", fromAddress, toAddress, maxHops: 8, pathLimit: 100 },
  ]);
  assert.deepEqual(response.body.data, {
    tokenSymbol: "SOUL",
    fromAddress,
    toAddress,
    maxHops: 8,
    limit: 100,
    totalPaths: 7,
    truncated: true,
    items: [item],
  });
  assert.ok(
    cacheKeys.includes(
      `trace-paths:SOUL:directed-v2:${fromAddress}:${toAddress}:8:100`,
    ),
  );
});

test("GET /graph/token/:tokenSymbol accepts topHoldersLimit override", async () => {
  const app = createApiApp(createDeps());
  const response = await request(app).get(
    "/graph/token/SOUL?topHoldersLimit=25",
  );

  assert.equal(response.status, 200);
  assert.equal(response.body?.meta?.appliedLimits?.topHoldersLimit, 25);
  assert.equal(
    response.body?.meta?.appliedLimits?.edgeLimit,
    apiConfig.tokenGraphMaxEdges,
  );
  assert.equal(response.body?.meta?.totalNodeCount, 0);
  assert.equal(response.body?.meta?.totalEdgeCount, 0);
});

test("GET /graph/token/:tokenSymbol/max returns dedicated max mode graph", async () => {
  const app = createApiApp(createDeps());
  const response = await request(app).get("/graph/token/SOUL/max");

  assert.equal(response.status, 200);
  assert.equal(response.body?.meta?.mode, "max");
  assert.equal(response.body?.meta?.appliedLimits?.topHoldersLimit, 0);
  assert.equal(response.body?.meta?.appliedLimits?.edgeLimit, null);
  assert.equal(response.body?.meta?.totalNodeCount, 0);
  assert.equal(response.body?.meta?.totalEdgeCount, 0);
});

test("GET /graph/token/:tokenSymbol degrades to smaller graph when primary query fails", async () => {
  const deps = createDeps();
  let callCount = 0;
  deps.getFullTokenGraphImpl = async () => {
    callCount += 1;
    if (callCount === 1) {
      throw new Error("temporary graph failure");
    }

    return {
      totalSupply: 1000,
      nodes: [],
      edges: [],
    };
  };

  const app = createApiApp(deps);
  const response = await request(app).get(
    "/graph/token/KCAL?topHoldersLimit=25",
  );

  assert.equal(response.status, 200);
  assert.equal(response.body?.meta?.isPartial, true);
  assert.equal(response.body?.meta?.appliedLimits?.topHoldersLimit, 0);
  assert.equal(response.body?.meta?.degradedFrom?.topHoldersLimit, 25);
  assert.equal(
    response.body?.meta?.degradedFrom?.edgeLimit,
    apiConfig.tokenGraphMaxEdges,
  );
  assert.equal(response.body?.meta?.totalNodeCount, 0);
  assert.equal(response.body?.meta?.totalEdgeCount, 0);
});

test("POST /analytics/tokens/:tokenSymbol/refresh is disabled", async () => {
  const app = createApiApp(createDeps());
  const response = await request(app).post(
    "/analytics/tokens/SOUL/refresh?date=2026/01/01",
  );

  assert.equal(response.status, 403);
  assert.equal(response.body?.error?.code, "INVALID_REQUEST");
});

test("GET /analytics/tokens/:tokenSymbol/timeseries returns envelope", async () => {
  const deps = createDeps();
  deps.getTokenDailyMetricsImpl = async () => [
    {
      tokenSymbol: "SOUL",
      bucketDate: "2026-05-10",
      holderCount: 10,
      newHolderCount: 2,
      lostHolderCount: 1,
      activeWalletCount: 7,
      transactionCount: 15,
      transferVolume: 125.5,
      currentSupply: 1000,
      top10Share: 42.5,
      top50Share: 88.2,
      topWalletShare: 13.7,
      giniCoefficient: 0.62,
      medianTransferAmount: 3.1,
      avgTransferAmount: 8.4,
      updatedAt: new Date().toISOString(),
    },
  ];

  const app = createApiApp(deps);
  const response = await request(app).get(
    "/analytics/tokens/SOUL/timeseries?days=30",
  );

  assert.equal(response.status, 200);
  assert.equal(response.body?.data?.tokenSymbol, "SOUL");
  assert.equal(response.body?.data?.days, 30);
  assert.equal(Array.isArray(response.body?.data?.items), true);
  assert.equal(response.body?.data?.items?.length, 1);
});

test("GET /analytics/tokens/:tokenSymbol/top-movers returns envelope", async () => {
  const deps = createDeps();
  deps.getTokenTopMoversImpl = async () => [
    {
      tokenSymbol: "SOUL",
      address: "P2Kexample",
      latestDate: "2026-05-10",
      baselineDate: "2026-05-03",
      latestBalance: 100,
      baselineBalance: 70,
      deltaBalance: 30,
      deltaPct: 42.857,
    },
  ];

  const app = createApiApp(deps);
  const response = await request(app).get(
    "/analytics/tokens/SOUL/top-movers?windowDays=7&limit=5",
  );

  assert.equal(response.status, 200);
  assert.equal(response.body?.data?.tokenSymbol, "SOUL");
  assert.equal(response.body?.data?.windowDays, 7);
  assert.equal(response.body?.data?.limit, 5);
  assert.equal(Array.isArray(response.body?.data?.items), true);
});

test("GET /labels/nodes returns envelope and forwards filters", async () => {
  const deps = createDeps();
  let captured: Record<string, unknown> = {};
  deps.getLabeledNodesImpl = async (options) => {
    captured = options as Record<string, unknown>;
    return {
      page: Number(options.page),
      pageSize: Number(options.pageSize),
      total: 1,
      appliedFilters: {
        tokenSymbol: options.tokenSymbol,
      },
      items: [
        {
          tokenSymbol: "SOUL",
          address: "P2Kexample",
          label: "Hub",
          labelConfidence: 0.92,
        },
      ],
    };
  };

  const app = createApiApp(deps);
  const response = await request(app).get(
    "/labels/nodes?tokenSymbol=SOUL&label=Hub&minConfidence=0.8&page=2&pageSize=10",
  );

  assert.equal(response.status, 200);
  assert.equal(response.body?.data?.total, 1);
  assert.equal(response.body?.meta?.pagination?.page, 2);
  assert.equal(response.body?.meta?.pagination?.pageSize, 10);
  assert.equal(captured?.tokenSymbol, "SOUL");
  assert.equal(captured?.label, "Hub");
  assert.equal(captured?.minConfidence, 0.8);
});

test("GET /labels/nodes validates confidence bounds", async () => {
  const app = createApiApp(createDeps());
  const response = await request(app).get("/labels/nodes?minConfidence=1.5");

  assert.equal(response.status, 400);
  assert.equal(response.body?.error?.code, "INVALID_REQUEST");
});

test("GET /transactions floors fractional pages", async () => {
  const deps = createDeps();
  let capturedPage: unknown;
  deps.getTransactionsPageImpl = async (options) => {
    capturedPage = options.page;
    return { items: [], total: 0, page: options.page, pageSize: 50 };
  };

  const app = createApiApp(deps);
  const response = await request(app).get("/transactions?page=2.7");

  assert.equal(response.status, 200);
  assert.equal(capturedPage, 2);
  assert.equal(response.body?.meta?.pagination?.page, 2);
});

test("GET /transactions rejects pages beyond the maximum offset", async () => {
  const deps = createDeps();
  let called = false;
  deps.getTransactionsPageImpl = async () => {
    called = true;
    return { items: [], total: 0, page: 1, pageSize: 50 };
  };

  const app = createApiApp(deps);
  const response = await request(app).get("/transactions?page=1e308");

  assert.equal(response.status, 400);
  assert.equal(response.body?.error?.code, "PAGINATION_INVALID");
  assert.equal(called, false);
});

test("unexpected route errors return a generic message", async () => {
  const deps = createDeps();
  deps.getAvailableTokensImpl = async () => {
    throw new Error("connect ECONNREFUSED 10.0.0.5:5432");
  };
  const originalConsoleError = console.error;
  console.error = () => {};

  try {
    const app = createApiApp(deps);
    const response = await request(app).get("/tokens");

    assert.equal(response.status, 500);
    assert.equal(response.body?.error?.code, "INTERNAL_ERROR");
    assert.doesNotMatch(JSON.stringify(response.body), /ECONNREFUSED/);
  } finally {
    console.error = originalConsoleError;
  }
});

test("GET /health does not expose database error details", async () => {
  const deps = createDeps();
  deps.testDatabaseConnectionImpl = async () => {
    throw new Error("connect ECONNREFUSED 10.0.0.5:5432");
  };
  const originalConsoleError = console.error;
  console.error = () => {};

  try {
    const app = createApiApp(deps);
    const response = await request(app).get("/health");

    assert.equal(response.status, 503);
    assert.equal(response.body?.data?.database, "down");
    assert.doesNotMatch(JSON.stringify(response.body), /ECONNREFUSED/);
  } finally {
    console.error = originalConsoleError;
  }
});

test("GET /graph/address/:address/staged returns staged payload", async () => {
  const deps = createDeps();
  deps.getAddressSubgraphImpl = async (
    tokenSymbol: string,
    address: string,
    depth: number,
  ) => ({
    tokenSymbol,
    rootAddress: address,
    depth,
    nodes: [],
    edges: [],
  });
  deps.getAddressConnectionsImpl = async () => [
    {
      counterparty: "P2KexampleCounterparty",
      totalVolume: 10,
      transactionCount: 2,
    },
  ];

  const app = createApiApp(deps);
  const response = await request(app).get(
    "/graph/address/P2KDFxeeHNXsofabZmQ4L7d9B7n2Cm4S62GQsMqscGCJcnZ/staged?token=SOUL&stage=connections",
  );

  assert.equal(response.status, 200);
  assert.equal(response.body?.data?.stage, "connections");
  assert.equal(Array.isArray(response.body?.data?.connections), true);
  assert.equal(response.body?.data?.nextStage, "full");
});

test("GET /precomputed/tokens/:tokenSymbol/overview hydrates and returns precomputed source", async () => {
  const deps = createDeps();
  let refreshCalled = false;
  let cacheHit = false;

  deps.refreshTokenPrecomputedViewsImpl = async () => {
    refreshCalled = true;
    cacheHit = true;
  };

  deps.getPrecomputedApiViewImpl = async () => {
    if (!cacheHit) {
      return null;
    }

    return {
      tokenSymbol: "SOUL",
      generatedAt: new Date().toISOString(),
      metadata: { symbol: "SOUL" },
    };
  };

  const app = createApiApp(deps);
  const response = await request(app).get("/precomputed/tokens/SOUL/overview");

  assert.equal(response.status, 200);
  assert.equal(refreshCalled, true);
  assert.equal(response.body?.data?.source, "precomputed");
  assert.equal(response.body?.data?.tokenSymbol, "SOUL");
});

test("GET /prices/:tokenSymbol returns a cached price quote envelope", async () => {
  const requestedSymbols: string[] = [];
  const deps = createDeps();
  deps.getTokenPriceImpl = async (tokenSymbol: string) => {
    requestedSymbols.push(tokenSymbol);
    return {
      tokenSymbol: "KCAL",
      priceUsd: 2.4738e-8,
      priceChange24h: null,
      source: "phantasma-explorer",
      fetchedAt: "2026-10-09T13:00:00.000Z",
      stale: false,
    };
  };
  const app = createApiApp(deps);

  const response = await request(app).get("/prices/KCAL");

  assert.equal(response.status, 200);
  assert.deepEqual(requestedSymbols, ["KCAL"]);
  assert.equal(response.body?.data?.priceUsd, 2.4738e-8);
  assert.equal(response.body?.meta?.source, "phantasma-explorer");
  assert.equal(response.body?.meta?.stale, false);
});

test("GET /prices/:tokenSymbol rejects invalid symbols", async () => {
  const app = createApiApp(createDeps());
  const response = await request(app).get("/prices/bad%20symbol!");

  assert.equal(response.status, 400);
  assert.equal(response.body?.error?.code, "TOKEN_SYMBOL_INVALID");
});


test("adds security headers, sanitizes X-Request-Id, and returns JSON 404 envelope", async () => {
  const app = createApiApp(createDeps());

  const validIdRes = await request(app)
    .get("/live")
    .set("X-Request-Id", "req_valid-123");
  assert.equal(validIdRes.status, 200);
  assert.equal(validIdRes.headers["x-request-id"], "req_valid-123");
  assert.equal(validIdRes.headers["x-content-type-options"], "nosniff");
  assert.equal(validIdRes.headers["referrer-policy"], "no-referrer");
  assert.equal(validIdRes.headers["x-frame-options"], "DENY");
  assert.equal(validIdRes.body?.data?.status, "alive");

  const unsafeIdRes = await request(app)
    .get("/unknown-route")
    .set("X-Request-Id", "bad id with spaces!");
  assert.equal(unsafeIdRes.status, 404);
  assert.equal(unsafeIdRes.body?.error?.code, "INVALID_REQUEST");
  assert.notEqual(unsafeIdRes.headers["x-request-id"], "bad id with spaces!");
});

test("exposes X-Detected-Country header from valid CDN country headers before cache middleware", async () => {
  const app = createApiApp(createDeps());

  const detectedRes = await request(app)
    .get("/sync-status")
    .set("Origin", "http://localhost:3001")
    .set("CF-IPCountry", "kr");
  assert.equal(detectedRes.status, 200);
  assert.equal(detectedRes.headers["x-detected-country"], "KR");
  assert.match(
    String(detectedRes.headers["access-control-expose-headers"] || ""),
    /X-Detected-Country/i,
  );

  const ignoredRes = await request(app)
    .get("/sync-status")
    .set("CF-IPCountry", "XX");
  assert.equal(ignoredRes.status, 200);
  assert.equal(ignoredRes.headers["x-detected-country"], undefined);
});

test("GET /openapi.json returns OpenAPI 3.1 document", async () => {
  const app = createApiApp(createDeps());
  const response = await request(app).get("/openapi.json");

  assert.equal(response.status, 200);
  assert.equal(response.body?.openapi, "3.1.0");
  assert.ok(response.body?.paths?.["/search"]);
  assert.ok(response.body?.paths?.["/wallets/summary"]);
  assert.ok(response.body?.paths?.["/analytics/tokens/{tokenSymbol}/highlights"]);
});

test("rate limiter returns 429 RATE_LIMITED with Retry-After and X-RateLimit headers when enabled", async () => {
  const deps = createDeps();
  deps.rateLimitEnabled = true;
  const app = createApiApp(deps);

  let lastRes = await request(app).get("/transactions");
  for (let i = 1; i < 31; i += 1) {
    lastRes = await request(app).get("/transactions");
  }

  assert.equal(lastRes.status, 429);
  assert.equal(lastRes.body?.error?.code, "RATE_LIMITED");
  assert.ok(lastRes.headers["retry-after"]);
  assert.ok(lastRes.headers["x-ratelimit-limit"]);
  assert.equal(lastRes.headers["x-ratelimit-remaining"], "0");
});

test("GET /transactions rejects inverted filter ranges and forwards cursor pagination", async () => {
  let capturedCursor: string | undefined;
  const deps = createDeps();
  deps.getTransactionsPageImpl = async (options) => {
    capturedCursor = options.cursor;
    return {
      page: 1,
      pageSize: 50,
      total: 100,
      nextCursor: "next-cursor-token",
      hasMore: true,
      items: [],
    };
  };
  const app = createApiApp(deps);

  const invalidRes = await request(app).get(
    "/transactions?minAmount=100&maxAmount=10",
  );
  assert.equal(invalidRes.status, 400);
  assert.equal(invalidRes.body?.error?.code, "FILTER_RANGE_INVALID");

  const validRes = await request(app).get(
    "/transactions?cursor=abcCursor123",
  );
  assert.equal(validRes.status, 200);
  assert.equal(capturedCursor, "abcCursor123");
  assert.equal(validRes.body?.meta?.pagination?.nextCursor, "next-cursor-token");
  assert.equal(validRes.body?.meta?.pagination?.hasMore, true);
});

test("GET /search validates params and returns matching holders", async () => {
  const deps = createDeps();
  deps.searchTokenHoldersImpl = async ({ tokenSymbol, query, limit }) => [
    {
      address: "P2KDFxeeHNXsofabZmQ4L7d9B7n2Cm4S62GQsMqscGCJcnZ",
      tokenSymbol,
      label: `Match ${query} (${limit})`,
      labelType: "exchange",
      balanceNormalized: "12345",
    },
  ];
  const app = createApiApp(deps);

  const shortQuery = await request(app).get("/search?token=SOUL&q=a");
  assert.equal(shortQuery.status, 400);
  assert.equal(shortQuery.body?.error?.code, "INVALID_REQUEST");

  const okRes = await request(app).get("/search?token=SOUL&q=Phantasma&limit=5");
  assert.equal(okRes.status, 200);
  assert.equal(okRes.body?.data?.items?.length, 1);
  assert.equal(okRes.body?.data?.items?.[0]?.label, "Match Phantasma (5)");
});

test("GET /wallets/summary validates addresses and returns batch summary", async () => {
  const addr1 = "P2K8mNxHvT3qAaBpFsuWcY9JeGKd4kQ7Rmj6CiDyEF";
  const addr2 = "P2Kd4TsHvN8wMqBbCpRsuY3K7Je5FXZ9kQ6Lmj4WXyz";
  const deps = createDeps();
  deps.getWalletSummariesImpl = async ({ tokenSymbol, addresses }) =>
    addresses.map((address) => ({
      address,
      tokenSymbol,
      label: "Watched",
      labelType: "whale",
      balanceNormalized: "500",
      sharePct: 5,
      deltaBalance: 25,
      deltaPct: 5.26,
    }));
  const app = createApiApp(deps);

  const invalidRes = await request(app).get(
    "/wallets/summary?token=SOUL&addresses=not-a-valid-address",
  );
  assert.equal(invalidRes.status, 400);
  assert.equal(invalidRes.body?.error?.code, "ADDRESS_INVALID");

  const okRes = await request(app).get(
    `/wallets/summary?token=SOUL&addresses=${addr1},${addr2},${addr1}&windowDays=7`,
  );
  assert.equal(okRes.status, 200);
  assert.equal(okRes.body?.data?.items?.length, 2);
  assert.equal(okRes.body?.data?.items?.[0]?.deltaBalance, 25);
});

test("GET /analytics/tokens/:tokenSymbol/highlights returns narrative summary", async () => {
  const deps = createDeps();
  deps.getTokenTopMoversImpl = async () => [
    {
      tokenSymbol: "SOUL",
      address: "P2K8mNxHvT3qAaBpFsuWcY9JeGKd4kQ7Rmj6CiDyEF",
      label: "Treasury",
      labelType: "treasury",
      latestDate: "2026-12-01",
      baselineDate: "2026-11-30",
      latestBalance: 250000,
      baselineBalance: 100000,
      deltaBalance: 150000,
      deltaPct: 150,
    },
  ];
  deps.getTokenDailyMetricsImpl = async () => [
    {
      tokenSymbol: "SOUL",
      bucketDate: "2026-11-24",
      holderCount: 100,
      newHolderCount: 2,
      lostHolderCount: 1,
      activeWalletCount: 40,
      transactionCount: 120,
      transferVolume: 5000,
      currentSupply: 1000000,
      top10Share: 61.5,
      top50Share: 80,
      topWalletShare: 20,
      giniCoefficient: 0.7,
      medianTransferAmount: 10,
      avgTransferAmount: 40,
      updatedAt: null,
    },
    {
      tokenSymbol: "SOUL",
      bucketDate: "2026-12-01",
      holderCount: 105,
      newHolderCount: 5,
      lostHolderCount: 0,
      activeWalletCount: 52,
      transactionCount: 180,
      transferVolume: 8500,
      currentSupply: 1000000,
      top10Share: 62.5,
      top50Share: 81,
      topWalletShare: 21,
      giniCoefficient: 0.71,
      medianTransferAmount: 12,
      avgTransferAmount: 45,
      updatedAt: null,
    },
  ];
  const app = createApiApp(deps);

  const response = await request(app).get(
    "/analytics/tokens/SOUL/highlights",
  );
  assert.equal(response.status, 200);
  assert.equal(response.body?.data?.top10ShareCurrent, 62.5);
  assert.equal(response.body?.data?.top10ShareDelta7d, 1);
  assert.equal(response.body?.data?.biggestInflow?.label, "Treasury");
  assert.ok(Array.isArray(response.body?.data?.highlights));
  assert.equal(response.body?.data?.highlights?.length, 2);
});

test("reconcileTokenGraphWithLiveBalances bounds RPC concurrency and caches lookups", async () => {
  const deps = createDeps();
  let inFlight = 0;
  let maxObservedInFlight = 0;
  let rpcCalls = 0;

  const nodes = Array.from({ length: 20 }, (_, i) => ({
    address: `P2K${String(i + 1).padStart(32, "A")}`,
    balance: "100",
    balanceNormalized: "100",
  }));

  deps.getFullTokenGraphImpl = async () => ({
    totalSupply: "1000",
    nodes,
    edges: [],
  });
  deps.rpcClient.getAccount = async () => {
    rpcCalls += 1;
    inFlight += 1;
    maxObservedInFlight = Math.max(maxObservedInFlight, inFlight);
    await new Promise((resolve) => setTimeout(resolve, 8));
    inFlight -= 1;
    return {
      balances: [{ symbol: "SOUL", amount: "4000000000" }],
      stake: "0",
    };
  };

  const app = createApiApp(deps);
  const res1 = await request(app).get("/graph/token/SOUL");
  assert.equal(res1.status, 200);
  assert.ok(maxObservedInFlight <= apiConfig.reconcileConcurrency);
  assert.equal(rpcCalls, 20);

  // Second request within cache TTL reuses per-client account cache without hitting RPC again.
  const res2 = await request(app).get("/graph/token/SOUL");
  assert.equal(res2.status, 200);
  assert.equal(rpcCalls, 20);
});

test("analytics routes normalize lowercase tokenSymbol and compute accurate highlights day span", async () => {
  const deps = createDeps();
  let metricsTokenArg = "";
  let moversTokenArg = "";
  deps.getTokenDailyMetricsImpl = async (tokenSymbol) => {
    metricsTokenArg = tokenSymbol;
    return [
      {
        tokenSymbol: "SOUL",
        bucketDate: "2026-11-28",
        holderCount: 90,
        newHolderCount: 1,
        lostHolderCount: 0,
        activeWalletCount: 20,
        transactionCount: 50,
        transferVolume: 2000,
        currentSupply: 1000000,
        top10Share: 50,
        top50Share: 75,
        topWalletShare: 18,
        giniCoefficient: 0.65,
        medianTransferAmount: 10,
        avgTransferAmount: 40,
        updatedAt: null,
      },
      {
        tokenSymbol: "SOUL",
        bucketDate: "2026-12-01",
        holderCount: 95,
        newHolderCount: 5,
        lostHolderCount: 0,
        activeWalletCount: 28,
        transactionCount: 70,
        transferVolume: 3000,
        currentSupply: 1000000,
        top10Share: 52.5,
        top50Share: 77,
        topWalletShare: 19,
        giniCoefficient: 0.66,
        medianTransferAmount: 12,
        avgTransferAmount: 42,
        updatedAt: null,
      },
    ];
  };
  deps.getTokenTopMoversImpl = async (tokenSymbol) => {
    moversTokenArg = tokenSymbol;
    return [];
  };

  const app = createApiApp(deps);
  const tsRes = await request(app).get("/analytics/tokens/soul/timeseries?days=7");
  assert.equal(tsRes.status, 200);
  assert.equal(metricsTokenArg, "SOUL");
  assert.equal(tsRes.body?.data?.tokenSymbol, "SOUL");

  const mvRes = await request(app).get("/analytics/tokens/soul/top-movers");
  assert.equal(mvRes.status, 200);
  assert.equal(moversTokenArg, "SOUL");
  assert.equal(mvRes.body?.data?.tokenSymbol, "SOUL");

  const hiRes = await request(app).get("/analytics/tokens/SOUL/highlights");
  assert.equal(hiRes.status, 200);
  const concentrationHighlight = hiRes.body?.data?.highlights?.find(
    (item: { kind?: string }) => item.kind === "concentration",
  );
  assert.match(String(concentrationHighlight?.detail || ""), /over 3d\)$/);
});

test("GET /labels/nodes forwards excludeNormal filter when enabled", async () => {
  const deps = createDeps();
  let captured: Record<string, unknown> = {};
  deps.getLabeledNodesImpl = async (options) => {
    captured = options as Record<string, unknown>;
    return { page: 1, pageSize: 50, total: 0, appliedFilters: {}, items: [] };
  };
  const app = createApiApp(deps);
  const response = await request(app).get(
    "/labels/nodes?tokenSymbol=SOUL&excludeNormal=true",
  );
  assert.equal(response.status, 200);
  assert.equal(captured.excludeNormal, true);
});

test("extractOnChainTokenIcon and GET /tokens/:tokenSymbol/icon serve safe on-chain images", async () => {
  const pngDataUri =
    "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

  assert.equal(
    extractOnChainTokenIcon({
      metadata: [{ key: "icon", value: pngDataUri }],
    }),
    pngDataUri,
  );
  assert.equal(
    extractOnChainTokenIcon({
      metadata: [{ key: "icon", value: "data:image/svg+xml;base64,PHN2Zz4=" }],
    }),
    null,
  );
  assert.equal(
    extractOnChainTokenIcon({ logo: "javascript:alert(1)" }),
    null,
  );

  const deps = createDeps();
  deps.getAvailableTokenIconSymbolsImpl = async () => ["ANGEL"];
  deps.getTokenIconImpl = async (tokenSymbol) =>
    tokenSymbol === "ANGEL" ? pngDataUri : null;

  const app = createApiApp(deps);
  const tokensRes = await request(app).get("/tokens");
  assert.equal(tokensRes.status, 200);
  assert.deepEqual(tokensRes.body?.data?.iconTokens, ["ANGEL"]);

  const iconRes = await request(app).get("/tokens/angel/icon");
  assert.equal(iconRes.status, 200);
  assert.equal(iconRes.headers["content-type"], "image/png");
  assert.equal(iconRes.headers["cross-origin-resource-policy"], "cross-origin");
  assert.ok(Buffer.isBuffer(iconRes.body) && iconRes.body.length > 0);

  const missingRes = await request(app).get("/tokens/SOUL/icon");
  assert.equal(missingRes.status, 404);
  assert.equal(missingRes.body?.error?.code, "TOKEN_ICON_NOT_FOUND");
});

test("GET /tokens intersects saturnTokens with tracked items and tolerates Saturn errors", async () => {
  const deps = createDeps();
  deps.getSaturnListedTokensImpl = async () => ["soul", "UNTRACKED", "SOUL"];
  const app = createApiApp(deps);

  const response = await request(app).get("/tokens");
  assert.equal(response.status, 200);
  assert.deepEqual(response.body?.data?.items, ["SOUL", "KCAL"]);
  assert.deepEqual(response.body?.data?.saturnTokens, ["SOUL"]);

  const failingDeps = createDeps();
  failingDeps.getSaturnListedTokensImpl = async () => {
    throw new Error("saturn offline");
  };
  const failingApp = createApiApp(failingDeps);
  const fallbackRes = await request(failingApp).get("/tokens");
  assert.equal(fallbackRes.status, 200);
  assert.deepEqual(fallbackRes.body?.data?.items, ["SOUL", "KCAL"]);
  assert.equal(fallbackRes.body?.data?.saturnTokens, undefined);
});

test("GET /saturn/trades returns envelope and validates token query param", async () => {
  const deps = createDeps();
  deps.getSaturnTradesImpl = async ({ tokenSymbol, limit }) => ({
    source: "onchain" as const,
    fetchedAt: "2026-12-01T18:30:00.000Z",
    items: [
      {
        id: "0xSWAP:P2K",
        txHash: "0xSWAP",
        timestamp: "2026-12-01T18:29:00.000Z",
        trader: "P2K",
        tokenIn: tokenSymbol || "KCAL",
        amountIn: 1200,
        tokenOut: "SOUL",
        amountOut: 25,
        valueUsd: null,
        kind: "swap" as const,
        source: "onchain" as const,
      },
    ].slice(0, limit),
  });

  const app = createApiApp(deps);
  const okRes = await request(app).get("/saturn/trades?limit=10");
  assert.equal(okRes.status, 200);
  assert.equal(okRes.body?.data?.source, "onchain");
  assert.equal(okRes.body?.data?.items?.length, 1);
  assert.equal(okRes.body?.data?.items?.[0]?.tokenOut, "SOUL");

  const invalidRes = await request(app).get("/saturn/trades?token=bad$sym");
  assert.equal(invalidRes.status, 400);
  assert.equal(invalidRes.body?.error?.code, "TOKEN_SYMBOL_INVALID");
});

test("GET /transactions forwards eventKind & includeGasFees and validates eventKind", async () => {
  const deps = createDeps();
  const capturedCalls: Array<Record<string, unknown>> = [];
  deps.getTransactionsPageImpl = async (options) => {
    capturedCalls.push(options as unknown as Record<string, unknown>);
    return { items: [], total: 0, page: 1, pageSize: 50 };
  };

  const app = createApiApp(deps);
  const mintRes = await request(app).get(
    "/transactions?token=SOUL&eventKind=mint&includeGasFees=true",
  );
  assert.equal(mintRes.status, 200);
  assert.equal(capturedCalls[0]?.eventKind, "mint");
  assert.equal(capturedCalls[0]?.includeGasFees, true);

  const allRes = await request(app).get("/transactions?token=KCAL&eventKind=all");
  assert.equal(allRes.status, 200);
  assert.equal(capturedCalls[1]?.eventKind, undefined);
  assert.equal(capturedCalls[1]?.includeGasFees, false);

  const invalidRes = await request(app).get(
    "/transactions?token=SOUL&eventKind=bogus",
  );
  assert.equal(invalidRes.status, 400);
  assert.equal(invalidRes.body?.error?.code, "EVENT_KIND_INVALID");
});

test("GET /tokens/:tokenSymbol/activity/:address returns rollup metrics including flow breakdown", async () => {
  const deps = createDeps();
  deps.getAddressActivityImpl = async () => [
    {
      date: "2026-12-01",
      txCount: 4,
      volume: 1200,
      incomingTxCount: 3,
      outgoingTxCount: 1,
      incomingVolume: 900,
      outgoingVolume: 300,
      netFlow: 600,
    },
  ];

  const app = createApiApp(deps);
  const res = await request(app).get(
    "/tokens/SOUL/activity/P2K8mNxHvT3qAaBpFsuWcY9JeGKd4kQ7Rmj6CiDyEF?days=30",
  );
  assert.equal(res.status, 200);
  assert.equal(res.body?.data?.items?.length, 1);
  assert.deepEqual(res.body?.data?.items?.[0], {
    date: "2026-12-01",
    txCount: 4,
    volume: 1200,
    incomingTxCount: 3,
    outgoingTxCount: 1,
    incomingVolume: 900,
    outgoingVolume: 300,
    netFlow: 600,
  });
});

test("GET /analytics/tokens/:tokenSymbol/health and /flows validate tokenSymbol and return contract", async () => {
  const deps = createDeps();
  let capturedHealthArgs: unknown[] = [];
  let capturedFlowsArgs: unknown[] = [];

  deps.getTokenHealthAnalyticsImpl = async (tokenSymbol, days) => {
    capturedHealthArgs = [tokenSymbol, days];
    return {
      tokenSymbol,
      days: days ?? 30,
      trackedSupply: 1000,
      currentSupply: 1000,
      untrackedSupply: 0,
      supplyCoveragePct: 100,
      holderCount: 42,
      concentration: {
        nakamotoCoefficient: 3,
        nakamotoTrackedCoefficient: 3,
        supplyBasis: "current_supply",
        hhiIndex: 1420.5,
        hhiTier: "low",
        giniCoefficient: 0.65,
        top10Share: 72.5,
        top50Share: 95.1,
        topWalletShare: 24.0,
      },
      issuance: {
        totalMinted: 100,
        totalBurned: 25,
        netIssuance: 75,
        daily: [],
      },
      holderBands: [],
      dormancy: {
        activeSupplyPct: 40,
        dormant90dPlusPct: 50,
        bands: [],
      },
      velocity: {
        periodVolume: 300,
        periodTurnoverPct: 30,
        annualizedVelocity: 3.65,
        avgDailyVelocityPct: 1,
        daily: [],
      },
      computedAt: "2026-12-03T12:00:00.000Z",
    };
  };

  deps.getTokenFlowAnalyticsImpl = async (tokenSymbol, days, options) => {
    capturedFlowsArgs = [tokenSymbol, days, options?.limit];
    return {
      tokenSymbol,
      days: days ?? 30,
      trackedSupply: 1000,
      whaleThresholdAmount: 0.5,
      whaleThresholdPct: 0.05,
      dex: {
        poolAddresses: ["S3dCxj4CLFc5WsFwDMuzP85dygnRzsWo7NVaecHurU2VmMA"],
        totalBuyVolume: 120,
        totalSellVolume: 80,
        netFlow: 40,
        totalBuyCount: 6,
        totalSellCount: 4,
        uniqueSwappers: 5,
        daily: [],
      },
      exchange: {
        trackedEntityCount: 2,
        totalInflowVolume: 50,
        totalOutflowVolume: 90,
        netFlow: -40,
        totalInflowCount: 2,
        totalOutflowCount: 3,
        daily: [],
      },
      entities: [],
      whaleTransfers: [],
      computedAt: "2026-12-03T12:00:00.000Z",
    };
  };

  const app = createApiApp(deps);

  const healthRes = await request(app).get(
    "/analytics/tokens/soul/health?days=7",
  );
  assert.equal(healthRes.status, 200);
  assert.deepEqual(capturedHealthArgs, ["SOUL", 7]);
  assert.equal(healthRes.body?.data?.concentration?.nakamotoCoefficient, 3);

  const flowsRes = await request(app).get(
    "/analytics/tokens/kcal/flows?days=90&limit=50",
  );
  assert.equal(flowsRes.status, 200);
  assert.deepEqual(capturedFlowsArgs, ["KCAL", 90, 50]);
  assert.equal(flowsRes.body?.data?.dex?.netFlow, 40);

  const badHealthRes = await request(app).get(
    "/analytics/tokens/BAD$SYM/health",
  );
  assert.equal(badHealthRes.status, 400);
  assert.equal(badHealthRes.body?.error?.code, "TOKEN_SYMBOL_INVALID");

  const badFlowsRes = await request(app).get(
    "/analytics/tokens/BAD$SYM/flows",
  );
  assert.equal(badFlowsRes.status, 400);
  assert.equal(badFlowsRes.body?.error?.code, "TOKEN_SYMBOL_INVALID");
});

test("GET /analytics/tokens/:tokenSymbol/network and /tokens/:tokenSymbol/wallet-intel/:address validate inputs and return contract", async () => {
  const deps = createDeps();
  let capturedNetworkArgs: unknown[] = [];
  let capturedWalletArgs: unknown[] = [];

  deps.getTokenNetworkAnalyticsImpl = async (tokenSymbol, options) => {
    capturedNetworkArgs = [
      tokenSymbol,
      options?.includeContracts,
      options?.limit,
    ];
    return {
      tokenSymbol,
      includeContracts: Boolean(options?.includeContracts),
      baseHolderCount: 100,
      multiTokenHolderCount: 60,
      multiTokenSharePct: 60,
      overlapPairs: [],
      smartMoneyHolders: [],
      centrality: { totalConnectedNodes: 10, topNodes: [] },
      labelTransitions: [],
      computedAt: "2026-12-03T18:00:00.000Z",
    };
  };

  deps.getWalletIntelImpl = async (tokenSymbol, address) => {
    capturedWalletArgs = [tokenSymbol, address];
    return {
      tokenSymbol,
      address,
      holdings: [],
      centrality: null,
      labelHistory: [],
      computedAt: "2026-12-03T18:00:00.000Z",
    };
  };

  const app = createApiApp(deps);

  const networkRes = await request(app).get(
    "/analytics/tokens/soul/network?includeContracts=true&limit=25",
  );
  assert.equal(networkRes.status, 200);
  assert.deepEqual(capturedNetworkArgs, ["SOUL", true, 25]);
  assert.equal(networkRes.body?.data?.includeContracts, true);

  const walletRes = await request(app).get(
    "/tokens/soul/wallet-intel/P2K8mNxHvT3qAaBpFsuWcY9JeGKd4kQ7Rmj6CiDyEF",
  );
  assert.equal(walletRes.status, 200);
  assert.deepEqual(capturedWalletArgs, [
    "SOUL",
    "P2K8mNxHvT3qAaBpFsuWcY9JeGKd4kQ7Rmj6CiDyEF",
  ]);

  const badAddressRes = await request(app).get(
    "/tokens/SOUL/wallet-intel/bad-addr",
  );
  assert.equal(badAddressRes.status, 400);
  assert.equal(badAddressRes.body?.error?.code, "ADDRESS_INVALID");
});
