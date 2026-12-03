import test from "node:test";
import assert from "node:assert/strict";
import {
  createSaturnTradesService,
  getSaturnOnChainListedTokens,
  parseSaturnxTrades,
  reconstructOnChainSaturnTrades,
} from "./saturnTradesService";

test("parseSaturnxTrades normalizes valid payloads and skips incomplete entries", () => {
  const trades = parseSaturnxTrades({
    data: {
      trades: [
        {
          id: "t1",
          txHash: "0xAAA",
          timestamp: "2026-12-01T18:00:00.000Z",
          trader: "P2K78Cj6nAGMsB1QV8qxruZWhspoyRP3XWKdcSppDKGTg5d",
          tokenInSymbol: "kcal",
          amountIn: "1250.5",
          tokenOutSymbol: "soul",
          amountOut: 22.4,
          valueUsd: "0.25",
          kind: "swap",
        },
        {
          txHash: "0xSELF",
          timestamp: "2026-12-01T18:00:00.000Z",
          tokenIn: "SOUL",
          amountIn: 10,
          tokenOut: "SOUL",
          amountOut: 10,
        },
        {
          txHash: "0xZERO",
          timestamp: "2026-12-01T18:00:00.000Z",
          tokenIn: "KCAL",
          amountIn: 0,
          tokenOut: "SOUL",
          amountOut: 5,
        },
      ],
    },
  });

  assert.equal(trades.length, 1);
  assert.deepEqual(trades[0], {
    id: "t1",
    txHash: "0xAAA",
    timestamp: "2026-12-01T18:00:00.000Z",
    trader: "P2K78Cj6nAGMsB1QV8qxruZWhspoyRP3XWKdcSppDKGTg5d",
    tokenIn: "KCAL",
    amountIn: 1250.5,
    tokenOut: "SOUL",
    amountOut: 22.4,
    valueUsd: 0.25,
    kind: "swap",
    source: "saturnx",
  });
});

test("reconstructOnChainSaturnTrades handles direct swaps, multi-hop routes, and arbitrage cycles", () => {
  const rows = [
    // Direct swap: KCAL -> SOUL (multi-hop via C cancels intermediate leg)
    {
      tx_hash: "0xSWAP1",
      trader: "P2KTRADER1",
      ts: "2026-12-01T18:10:00.000Z",
      legs: [
        { idx: 1, dir: "in" as const, sym: "KCAL", amt: 1000 },
        { idx: 2, dir: "out" as const, sym: "C", amt: 1.5 },
        { idx: 3, dir: "in" as const, sym: "C", amt: 1.5 },
        { idx: 4, dir: "out" as const, sym: "SOUL", amt: 20.5 },
      ],
    },
    // Arb cycle: user spends 361.4 KCAL and receives 349.2 KCAL + 1.63 TAZ? Wait: small profit on KCAL + flat TAZ
    {
      tx_hash: "0xARB1",
      trader: "P2KBOT1",
      ts: "2026-12-01T18:09:00.000Z",
      legs: [
        { idx: 1, dir: "out" as const, sym: "KCAL", amt: 361.4 },
        { idx: 2, dir: "in" as const, sym: "TAZ", amt: 1.63 },
        { idx: 3, dir: "out" as const, sym: "TAZ", amt: 1.63 },
        { idx: 4, dir: "in" as const, sym: "KCAL", amt: 349.2 },
      ],
    },
  ];

  const trades = reconstructOnChainSaturnTrades(rows);
  assert.equal(trades.length, 2);

  assert.equal(trades[0].txHash, "0xSWAP1");
  assert.equal(trades[0].tokenIn, "KCAL");
  assert.equal(trades[0].amountIn, 1000);
  assert.equal(trades[0].tokenOut, "SOUL");
  assert.equal(trades[0].amountOut, 20.5);
  assert.equal(trades[0].kind, "swap");
  assert.equal(trades[0].source, "onchain");

  assert.equal(trades[1].txHash, "0xARB1");
  assert.equal(trades[1].tokenIn, "TAZ");
  assert.equal(trades[1].tokenOut, "KCAL");
  assert.equal(trades[1].kind, "arb");
});

test("createSaturnTradesService uses SaturnX when reachable, caches, and falls back to on-chain", async () => {
  let saturnxCalls = 0;
  let fallbackCalls = 0;

  const primaryService = createSaturnTradesService({
    fetchImpl: async () => {
      saturnxCalls += 1;
      return {
        ok: true,
        status: 200,
        json: async () => [
          {
            txHash: "0xSAT1",
            timestamp: "2026-12-01T18:20:00.000Z",
            trader: "P2KUSER",
            tokenIn: "SOUL",
            amountIn: 100,
            tokenOut: "TAZ",
            amountOut: 2.5,
          },
        ],
      };
    },
    onChainFallbackImpl: async () => {
      fallbackCalls += 1;
      return [];
    },
  });

  const res1 = await primaryService.getRecentTrades({ tokenSymbol: "SOUL", limit: 10 });
  const res2 = await primaryService.getRecentTrades({ tokenSymbol: "SOUL", limit: 10 });
  assert.equal(res1.source, "saturnx");
  assert.equal(res1.items.length, 1);
  assert.equal(res2.items[0].txHash, "0xSAT1");
  assert.equal(saturnxCalls, 1);
  assert.equal(fallbackCalls, 0);

  const fallbackService = createSaturnTradesService({
    fetchImpl: async () => {
      throw new Error("network blocked");
    },
    onChainFallbackImpl: async ({ limit }) => [
      {
        id: "0xCHAIN1:P2K",
        txHash: "0xCHAIN1",
        timestamp: "2026-12-01T18:15:00.000Z",
        trader: "P2K",
        tokenIn: "KCAL",
        amountIn: 500,
        tokenOut: "SOUL",
        amountOut: 9.5,
        valueUsd: null,
        kind: "swap" as const,
        source: "onchain" as const,
      },
    ].slice(0, limit),
  });

  const fallbackRes = await fallbackService.getRecentTrades({ limit: 5 });
  assert.equal(fallbackRes.source, "onchain");
  assert.equal(fallbackRes.items[0].txHash, "0xCHAIN1");
});

test("getSaturnOnChainListedTokens queries pool balances and P2K transfers cleanly", async () => {
  const queries: Array<{ sql: string; params: unknown[] | undefined }> = [];
  const listed = await getSaturnOnChainListedTokens({
    poolAddresses: ["S3dPoolA", "S3dPoolB"],
    queryImpl: async (sql, params) => {
      queries.push({ sql, params });
      return {
        rows: [
          { token_symbol: " soul " },
          { token_symbol: "SOUL" },
          { token_symbol: "kcal" },
          { token_symbol: "bad symbol!" },
          { token_symbol: "RA" },
        ] as never[],
      };
    },
  });

  assert.equal(queries.length, 1);
  assert.match(queries[0].sql, /FROM public\.nodes/);
  assert.match(queries[0].sql, /FROM public\.transactions/);
  assert.deepEqual(queries[0].params, [["S3dPoolA", "S3dPoolB"]]);
  assert.deepEqual(listed, ["SOUL", "KCAL", "RA"]);
});
