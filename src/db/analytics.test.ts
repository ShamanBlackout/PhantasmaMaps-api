import test from "node:test";
import assert from "node:assert/strict";
import {
  buildTrailingDateSeries,
  classifyFlowCategory,
  computeConcentrationMetrics,
  computeHolderBands,
  computeNetworkCentrality,
  getTokenFlowAnalytics,
  getTokenHealthAnalytics,
  getTokenNetworkAnalytics,
  getTokenTopMovers,
  getWalletIntel,
  refreshTokenAnalyticsForDate,
} from "./analytics";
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

test("computeConcentrationMetrics and computeHolderBands calculate Nakamoto, HHI, and 5 bands", () => {
  const conc = computeConcentrationMetrics([400, 300, 200, 50, 40, 10]);
  assert.equal(conc.trackedSupply, 1000);
  assert.equal(conc.supplyBasis, "tracked_supply");
  assert.equal(conc.nakamotoCoefficient, 2); // 400 + 300 >= 500
  assert.equal(conc.nakamotoTrackedCoefficient, 2);
  // Shares: 40%, 30%, 20%, 5%, 4%, 1% -> HHI = 1600 + 900 + 400 + 25 + 16 + 1 = 2942
  assert.equal(conc.hhiIndex, 2942);
  assert.equal(conc.hhiTier, "high");
  assert.equal(conc.topWalletShare, 40);

  // Partial Gen3 supply coverage: balances sum to 700 out of 1000 currentSupply
  const partialConc = computeConcentrationMetrics([350, 150, 100, 100], 1000);
  assert.equal(partialConc.trackedSupply, 700);
  assert.equal(partialConc.supplyBasis, "current_supply");
  assert.equal(partialConc.nakamotoCoefficient, 2); // 350 + 150 >= 500
  assert.equal(partialConc.nakamotoTrackedCoefficient, 1); // 350 >= 350
  assert.equal(partialConc.topWalletShare, 35);
  assert.equal(partialConc.top10Share, 70);
  assert.equal(partialConc.hhiIndex, 1650); // 35^2 + 15^2 + 10^2 + 10^2 = 1225 + 225 + 100 + 100
  assert.equal(partialConc.giniCoefficient, computeConcentrationMetrics([350, 150, 100, 100]).giniCoefficient);

  // Sub-50% Gen3 supply coverage: balances sum to 400 out of 1000 currentSupply
  const subHalfConc = computeConcentrationMetrics([250, 150], 1000);
  assert.equal(subHalfConc.trackedSupply, 400);
  assert.equal(subHalfConc.supplyBasis, "current_supply");
  assert.equal(subHalfConc.nakamotoCoefficient, null);
  assert.equal(subHalfConc.nakamotoTrackedCoefficient, 1);

  const cleanBands = computeHolderBands([60, 20, 5, 0.5, 0.02], 1000);
  assert.deepEqual(
    cleanBands.map((b) => [b.band, b.holderCount]),
    [
      ["shrimp", 1],
      ["fish", 1],
      ["dolphin", 1],
      ["shark", 1],
      ["whale", 1],
    ],
  );
  assert.equal(buildTrailingDateSeries(3, new Date("2026-12-03T12:00:00Z")).length, 3);
});

test("classifyFlowCategory labels DEX buys/sells, exchange flows, and whale transfers", () => {
  const poolSet = new Set(["S3dPoolA"]);
  const exchangeSet = new Set(["P2KExchangeB"]);

  assert.equal(
    classifyFlowCategory({
      fromAddress: "S3dPoolA",
      toAddress: "P2KUser",
      poolSet,
      exchangeSet,
    }),
    "dex_buy",
  );
  assert.equal(
    classifyFlowCategory({
      fromAddress: "P2KUser",
      toAddress: "S3dPoolA",
      poolSet,
      exchangeSet,
    }),
    "dex_sell",
  );
  assert.equal(
    classifyFlowCategory({
      fromAddress: "P2KUser",
      toAddress: "P2KExchangeB",
      poolSet,
      exchangeSet,
    }),
    "exchange_inflow",
  );
  assert.equal(
    classifyFlowCategory({
      fromAddress: "P2KExchangeB",
      toAddress: "P2KUser",
      poolSet,
      exchangeSet,
    }),
    "exchange_outflow",
  );
  assert.equal(
    classifyFlowCategory({
      fromAddress: "P2KUser1",
      toAddress: "P2KUser2",
      poolSet,
      exchangeSet,
    }),
    "whale_transfer",
  );
});

test("getTokenHealthAnalytics and getTokenFlowAnalytics aggregate mocked DB rows cleanly", async () => {
  const todayStr = new Date().toISOString().slice(0, 10);
  const health = await getTokenHealthAnalytics("SOUL", 7, async (sql) => {
    if (sql.includes("FROM token_metadata")) {
      assert.doesNotMatch(sql, /\bholder_count\b/);
      return { rows: [{ current_supply_normalized: "1000" }] };
    }
    if (sql.includes("FROM nodes") && !sql.includes("holder_activity")) {
      return {
        rows: [
          { balance_normalized: "600" },
          { balance_normalized: "300" },
          { balance_normalized: "100" },
        ],
      };
    }
    if (sql.includes("event_kind IN ('mint', 'burn')")) {
      return {
        rows: [
          {
            bucket_date: todayStr,
            minted_amount: "50",
            burned_amount: "10",
            mint_count: 1,
            burn_count: 1,
          },
        ],
      };
    }
    if (sql.includes("holder_activity")) {
      return {
        rows: [
          { band: "active_30d", holder_count: 2, total_balance: "700" },
          { band: "dormant_180_365d", holder_count: 1, total_balance: "300" },
        ],
      };
    }
    return {
      rows: [
        {
          bucket_date: todayStr,
          transfer_volume: "200",
          current_supply: "1000",
          transaction_count: 5,
        },
      ],
    };
  });

  assert.equal(health.tokenSymbol, "SOUL");
  assert.equal(health.untrackedSupply, 0);
  assert.equal(health.supplyCoveragePct, 100);
  assert.equal(health.concentration.supplyBasis, "current_supply");
  assert.equal(health.concentration.nakamotoCoefficient, 1);
  assert.equal(health.concentration.nakamotoTrackedCoefficient, 1);
  assert.equal(health.issuance.netIssuance, 40);
  assert.equal(health.issuance.daily.length, 7);
  assert.equal(health.dormancy.activeSupplyPct, 70);
  assert.equal(health.velocity.periodVolume, 200);

  const partialHealth = await getTokenHealthAnalytics("SOUL", 7, async (sql) => {
    if (sql.includes("FROM token_metadata")) {
      return { rows: [{ current_supply_normalized: "1000" }] };
    }
    if (sql.includes("FROM nodes") && !sql.includes("holder_activity")) {
      return {
        rows: [
          { balance_normalized: "350" },
          { balance_normalized: "150" },
          { balance_normalized: "100" },
          { balance_normalized: "100" },
        ],
      };
    }
    return { rows: [] };
  });

  assert.equal(partialHealth.trackedSupply, 700);
  assert.equal(partialHealth.currentSupply, 1000);
  assert.equal(partialHealth.untrackedSupply, 300);
  assert.equal(partialHealth.supplyCoveragePct, 70);
  assert.equal(partialHealth.concentration.supplyBasis, "current_supply");
  assert.equal(partialHealth.concentration.nakamotoCoefficient, 2);
  assert.equal(partialHealth.concentration.nakamotoTrackedCoefficient, 1);

  const flows = await getTokenFlowAnalytics("SOUL", 7, {
    poolAddresses: ["S3dCxj4CLFc5WsFwDMuzP85dygnRzsWo7NVaecHurU2VmMA"],
    queryImpl: async (sql) => {
      if (sql.includes("AS tracked_supply")) {
        return { rows: [{ tracked_supply: "1000" }] };
      }
      if (sql.includes("AS balance_normalized") && sql.includes("FROM nodes")) {
        return {
          rows: [
            {
              address: "P2KKuCoinWallet1111111111111111111",
              label: "KuCoin Hot Wallet",
              label_type: "exchange",
              balance_normalized: "150",
            },
          ],
        };
      }
      if (sql.includes("AS buy_volume")) {
        return {
          rows: [
            {
              bucket_date: todayStr,
              buy_volume: "80",
              sell_volume: "30",
              buy_count: 3,
              sell_count: 1,
              unique_swappers: 2,
            },
          ],
        };
      }
      if (sql.includes("AS unique_swappers") && !sql.includes("GROUP BY")) {
        return { rows: [{ unique_swappers: 2 }] };
      }
      if (sql.includes("AS inflow_volume") && sql.includes("GROUP BY 1") && sql.includes("bucket_date")) {
        return {
          rows: [
            {
              bucket_date: todayStr,
              inflow_volume: "20",
              outflow_volume: "60",
              inflow_count: 1,
              outflow_count: 2,
            },
          ],
        };
      }
      if (sql.includes("AS entity_address")) {
        return { rows: [] };
      }
      if (sql.includes("FROM transactions t")) {
        return {
          rows: [
            {
              tx_hash: "0xabc",
              event_index: 0,
              timestamp: new Date().toISOString(),
              from_address: "P2KKuCoinWallet1111111111111111111",
              from_label: "KuCoin Hot Wallet",
              from_label_type: "exchange",
              to_address: "P2KBuyer111111111111111111111111111",
              to_label: null,
              to_label_type: null,
              amount_normalized: "40",
            },
          ],
        };
      }
      return { rows: [] };
    },
  });

  assert.equal(flows.dex.totalBuyVolume, 80);
  assert.equal(flows.dex.totalSellVolume, 30);
  assert.equal(flows.dex.uniqueSwappers, 2);
  assert.equal(flows.exchange.netFlow, -40);
  assert.equal(flows.whaleTransfers[0]?.category, "exchange_outflow");
});

test("computeNetworkCentrality ranks hub nodes highest and computes twoHopReach", () => {
  const res = computeNetworkCentrality([
    { address: "HUB", counterparty: "A", totalVolume: 500 },
    { address: "HUB", counterparty: "B", totalVolume: 400 },
    { address: "HUB", counterparty: "C", totalVolume: 300 },
    { address: "A", counterparty: "D", totalVolume: 50 },
  ]);

  assert.equal(res.totalConnectedNodes, 5);
  assert.equal(res.topNodes[0]?.address, "HUB");
  assert.equal(res.topNodes[0]?.rank, 1);
  assert.equal(res.topNodes[0]?.degree, 3);
  assert.equal(res.topNodes[0]?.twoHopReach, 4); // deg(A)=2 + deg(B)=1 + deg(C)=1
  assert.ok((res.topNodes[0]?.centralityScore ?? 0) > (res.topNodes[1]?.centralityScore ?? 0));
});

test("getTokenNetworkAnalytics and getWalletIntel aggregate overlap, centrality, and label history", async () => {
  const network = await getTokenNetworkAnalytics("SOUL", {
    includeContracts: false,
    limit: 10,
    queryImpl: async (sql, params) => {
      if (sql.includes("AS multi_token_holder_count")) {
        assert.equal(params?.[1], "^P[a-zA-Z0-9]{20,}$");
        return {
          rows: [
            {
              base_holder_count: 100,
              base_supply: "1000000",
              multi_token_holder_count: 75,
            },
          ],
        };
      }
      if (sql.includes("AS shared_holders")) {
        return {
          rows: [
            {
              token_symbol: "KCAL",
              shared_holders: 80,
              other_holders: 160,
              shared_base_balance: "500000",
            },
          ],
        };
      }
      if (sql.includes("AS other_tokens")) {
        return {
          rows: [
            {
              address: "P2KHub111111111111111111111111111111",
              label: "Hub",
              label_type: "hub",
              base_balance: "200000",
              token_count: 3,
              other_tokens: [
                { tokenSymbol: "KCAL", balance: 50000 },
                { tokenSymbol: "TAZ", balance: 1000 },
              ],
            },
          ],
        };
      }
      if (sql.includes("FROM public.address_connections")) {
        return {
          rows: [
            {
              address: "P2KHub111111111111111111111111111111",
              counterparty: "P2KPeer11111111111111111111111111111",
              total_volume: "5000",
            },
          ],
        };
      }
      if (sql.includes("FROM public.node_label_history")) {
        return {
          rows: [
            {
              id: "12",
              address: "P2KHub111111111111111111111111111111",
              previous_label: "Accumulator",
              previous_label_type: "accumulator",
              new_label: "Hub",
              new_label_type: "hub",
              label_source: "heuristic_rubric_v2",
              label_confidence: "0.99",
              changed_at: "2026-12-01T17:09:40.000Z",
            },
          ],
        };
      }
      if (sql.includes("address = ANY")) {
        return {
          rows: [
            {
              address: "P2KHub111111111111111111111111111111",
              label: "Hub",
              label_type: "hub",
              balance_normalized: "200000",
            },
          ],
        };
      }
      return { rows: [] };
    },
  });

  assert.equal(network.multiTokenSharePct, 75);
  assert.equal(network.overlapPairs[0]?.tokenSymbol, "KCAL");
  assert.equal(network.overlapPairs[0]?.baseOverlapPct, 80);
  assert.equal(network.smartMoneyHolders[0]?.otherTokens.length, 2);
  assert.equal(network.centrality.topNodes[0]?.address, "P2KHub111111111111111111111111111111");
  assert.equal(network.labelTransitions[0]?.newLabel, "Hub");

  const wallet = await getWalletIntel(
    "SOUL",
    "P2KHub111111111111111111111111111111",
    async (sql) => {
      if (sql.includes("LEFT JOIN public.token_metadata")) {
        return {
          rows: [
            {
              token_symbol: "SOUL",
              balance_normalized: "200000",
              label: "Hub",
              label_type: "hub",
              current_supply: "1000000",
            },
            {
              token_symbol: "KCAL",
              balance_normalized: "50000",
              label: null,
              label_type: null,
              current_supply: "500000",
            },
          ],
        };
      }
      if (sql.includes("FROM public.address_connections")) {
        return {
          rows: [
            {
              address: "P2KHub111111111111111111111111111111",
              counterparty: "P2KPeer11111111111111111111111111111",
              total_volume: "5000",
            },
          ],
        };
      }
      return {
        rows: [
          {
            id: "12",
            address: "P2KHub111111111111111111111111111111",
            previous_label: "Accumulator",
            previous_label_type: "accumulator",
            new_label: "Hub",
            new_label_type: "hub",
            label_source: "heuristic_rubric_v2",
            label_confidence: "0.99",
            changed_at: "2026-12-01T17:09:40.000Z",
          },
        ],
      };
    },
  );

  assert.equal(wallet.holdings.length, 2);
  assert.equal(wallet.holdings[0]?.sharePct, 20);
  assert.equal(wallet.centrality?.rank, 1);
  assert.equal(wallet.labelHistory[0]?.previousLabel, "Accumulator");
});
