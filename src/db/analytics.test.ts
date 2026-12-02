import test from "node:test";
import assert from "node:assert/strict";
import { getTokenTopMovers, refreshTokenAnalyticsForDate } from "./analytics";
import { databasePool } from "./connection";

test("top mover query reconciles rolling transactions against node balances and excludes phantom gains", async () => {
  const originalQuery = Object.getOwnPropertyDescriptor(databasePool, "query");
  let queryText: string | undefined;
  Object.defineProperty(databasePool, "query", {
    configurable: true,
    value: async (text: string) => {
      queryText = text;
      return {
        rows: [
          {
            token_symbol: "KCAL",
            address: "P2K4gBGN4fTe8b3c4d5e6f7g8h9i0j1k2l3m",
            label: null,
            label_type: null,
            label_source: null,
            label_confidence: null,
            latest_date: "2026-12-01",
            baseline_date: "2026-11-24",
            latest_balance: "100",
            baseline_balance: "0",
            delta_balance: "100",
            delta_pct: null,
          },
        ],
      };
    },
  });

  let rows;
  try {
    rows = await getTokenTopMovers("KCAL", 7, 10);
  } finally {
    if (originalQuery) {
      Object.defineProperty(databasePool, "query", originalQuery);
    } else {
      Reflect.deleteProperty(databasePool, "query");
    }
  }

  assert.ok(queryText);
  assert.match(queryText, /FROM transactions t/);
  assert.match(queryText, /to_address ~ '\^\[PS\]/);
  assert.match(queryText, /from_address ~ '\^\[PS\]/);
  assert.match(queryText, /COALESCE\(t\.event_kind, 'transfer'\)/);
  assert.match(queryText, /event_kind IN \('burn', 'gas_fee'\)/);
  assert.match(queryText, /LEFT JOIN nodes n/);
  assert.match(queryText, /w\.raw_delta > GREATEST\(0::numeric, n\.balance_normalized\)/);
  assert.match(queryText, /ELSE NULL\s+END AS delta_pct/);
  assert.equal(rows[0].deltaPct, null);
});

test("refreshTokenAnalyticsForDate handles event_kind, missing metadata, and wallet filters on both rollup paths", async () => {
  const originalConnect = Object.getOwnPropertyDescriptor(
    databasePool,
    "connect",
  );
  const executedQueries: string[] = [];
  let hasPrior = false;

  Object.defineProperty(databasePool, "connect", {
    configurable: true,
    value: async () => ({
      query: async (text: string) => {
        const sql = String(text);
        executedQueries.push(sql);
        if (sql.includes("AS has_prior")) {
          return { rows: [{ has_prior: hasPrior }] };
        }
        return { rows: [], rowCount: 0 };
      },
      release: () => {},
    }),
  });

  try {
    hasPrior = true;
    await refreshTokenAnalyticsForDate(
      "SOUL",
      new Date("2026-12-01T00:00:00Z"),
    );

    hasPrior = false;
    await refreshTokenAnalyticsForDate(
      "KCAL",
      new Date("2026-12-01T00:00:00Z"),
    );
  } finally {
    if (originalConnect) {
      Object.defineProperty(databasePool, "connect", originalConnect);
    } else {
      Reflect.deleteProperty(databasePool, "connect");
    }
  }

  const incrementalInsert = executedQueries.find(
    (q) => q.includes("INSERT INTO wallet_daily_balances") && q.includes("prev_balances"),
  );
  const fullInsert = executedQueries.find(
    (q) => q.includes("INSERT INTO wallet_daily_balances") && !q.includes("prev_balances"),
  );
  const activityInsert = executedQueries.find((q) =>
    q.includes("INSERT INTO wallet_daily_activity"),
  );
  const metricsInsert = executedQueries.find((q) =>
    q.includes("INSERT INTO token_daily_metrics"),
  );

  assert.ok(incrementalInsert);
  assert.match(incrementalInsert, /COALESCE\(event_kind, 'transfer'\) = 'mint'/);
  assert.match(incrementalInsert, /COALESCE\(event_kind, 'transfer'\) IN \('burn', 'gas_fee'\)/);
  assert.match(incrementalInsert, /to_address ~ '\^\[PS\]/);
  assert.match(incrementalInsert, /COALESCE\(n\.label_type, n\.label\)/);

  assert.ok(fullInsert);
  assert.match(fullInsert, /COALESCE\(event_kind, 'transfer'\) = 'mint'/);
  assert.match(fullInsert, /COALESCE\(event_kind, 'transfer'\) IN \('burn', 'gas_fee'\)/);
  assert.match(fullInsert, /MIN\(timestamp\) AS first_seen_at/);

  assert.ok(activityInsert);
  assert.match(activityInsert, /WHERE event_kind IN \('transfer', 'mint'\)/);
  assert.match(activityInsert, /WHERE event_kind IN \('transfer', 'burn'\)/);

  assert.ok(metricsInsert);
  assert.match(
    metricsInsert,
    /COALESCE\(\s*\(\s*SELECT current_supply_normalized::numeric/s,
  );
  assert.match(metricsInsert, /COALESCE\(event_kind, 'transfer'\) = 'transfer'/);
  assert.match(metricsInsert, /COALESCE\(event_kind, 'transfer'\) = 'gas_fee'/);
  assert.match(metricsInsert, /gas_fee_count/);
  assert.match(metricsInsert, /gas_fee_volume/);
  assert.match(metricsInsert, /MAX\(holder_total\) > 1 AND MAX\(balance_total\) > 0/);
  assert.match(metricsInsert, /LEAST\(\s*1::numeric,\s*GREATEST\(\s*0::numeric/s);
});
