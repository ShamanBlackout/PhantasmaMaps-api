import test from "node:test";
import assert from "node:assert/strict";
import { databasePool } from "./connection";
import { getAddressActivity } from "./graphQueries";
import { getTransactionsPage } from "./listQueries";

test("getTransactionsPage excludes gas_fee by default and matches labeled counterparties", async () => {
  const originalQuery = Object.getOwnPropertyDescriptor(databasePool, "query");
  let capturedSql = "";
  let capturedParams: unknown[] = [];

  Object.defineProperty(databasePool, "query", {
    configurable: true,
    value: async (text: string, params: unknown[]) => {
      capturedSql = text;
      capturedParams = params;
      return { rows: [] };
    },
  });

  try {
    await getTransactionsPage({
      tokenSymbol: "KCAL",
      address: "P2K4gBGN4fTe8b3c4d5e6f7g8h9i0j1k2l3m",
      counterparty: "KuCoin",
      page: 1,
      pageSize: 50,
    });
  } finally {
    if (originalQuery) {
      Object.defineProperty(databasePool, "query", originalQuery);
    } else {
      Reflect.deleteProperty(databasePool, "query");
    }
  }

  assert.match(capturedSql, /COALESCE\(event_kind, 'transfer'\) <> 'gas_fee'/);
  assert.match(capturedSql, /EXISTS \(\s*SELECT 1 FROM public\.nodes n/);
  assert.match(capturedSql, /n\.label ILIKE \$/);
  assert.ok(capturedParams.includes("%KuCoin%"));
});

test("getTransactionsPage filters explicit eventKind and allows includeGasFees", async () => {
  const originalQuery = Object.getOwnPropertyDescriptor(databasePool, "query");
  const queries: Array<{ sql: string; params: unknown[] }> = [];

  Object.defineProperty(databasePool, "query", {
    configurable: true,
    value: async (text: string, params: unknown[]) => {
      queries.push({ sql: text, params });
      return { rows: [] };
    },
  });

  try {
    await getTransactionsPage({
      tokenSymbol: "KCAL",
      eventKind: "gas_fee",
      page: 1,
      pageSize: 25,
    });
    await getTransactionsPage({
      tokenSymbol: "KCAL",
      includeGasFees: true,
      page: 1,
      pageSize: 25,
    });
  } finally {
    if (originalQuery) {
      Object.defineProperty(databasePool, "query", originalQuery);
    } else {
      Reflect.deleteProperty(databasePool, "query");
    }
  }

  assert.match(queries[0].sql, /COALESCE\(event_kind, 'transfer'\) = \$2/);
  assert.equal(queries[0].params[1], "gas_fee");
  assert.doesNotMatch(queries[1].sql, /<> 'gas_fee'/);
});

test("getAddressActivity queries wallet_daily_activity first and falls back to UTC transactions excluding gas_fee", async () => {
  const originalQuery = Object.getOwnPropertyDescriptor(databasePool, "query");
  const executedSql: string[] = [];

  Object.defineProperty(databasePool, "query", {
    configurable: true,
    value: async (text: string) => {
      executedSql.push(text);
      if (executedSql.length === 1) {
        return {
          rows: [
            {
              date: "2026-12-01",
              tx_count: 3,
              volume: 450,
              incoming_tx_count: 2,
              outgoing_tx_count: 1,
              incoming_volume: 300,
              outgoing_volume: 150,
              net_flow: 150,
            },
          ],
        };
      }
      if (text.includes("FROM public.wallet_daily_activity")) {
        return { rows: [] };
      }
      return {
        rows: [
          {
            date: "2026-12-02",
            tx_count: 1,
            volume: 25,
            incoming_tx_count: 1,
            outgoing_tx_count: 0,
            incoming_volume: 25,
            outgoing_volume: 0,
            net_flow: 25,
          },
        ],
      };
    },
  });

  let rollupRows;
  let fallbackRows;
  try {
    rollupRows = await getAddressActivity("KCAL", "P2KAddr123", 30);
    fallbackRows = await getAddressActivity("KCAL", "P2KAddrFallback", 30);
  } finally {
    if (originalQuery) {
      Object.defineProperty(databasePool, "query", originalQuery);
    } else {
      Reflect.deleteProperty(databasePool, "query");
    }
  }

  assert.equal(rollupRows[0].netFlow, 150);
  assert.equal(rollupRows[0].incomingVolume, 300);
  assert.match(executedSql[0], /FROM public\.wallet_daily_activity/);
  assert.match(executedSql[2], /date_trunc\('day', timestamp AT TIME ZONE 'UTC'\)/);
  assert.match(executedSql[2], /COALESCE\(event_kind, 'transfer'\) <> 'gas_fee'/);
  assert.equal(fallbackRows[0].netFlow, 25);
});
