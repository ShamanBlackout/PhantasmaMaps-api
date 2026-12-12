import test from "node:test";
import assert from "node:assert/strict";
import { databasePool } from "./connection";
import {
  findAddressPaths,
  getAddressConnections,
  getAddressSubgraph,
  getFullTokenGraph,
} from "./graphQueries";

const transfers: Array<[string, string]> = [
  ["S", "A"],
  ["A", "T"],
  ["S", "C"],
  // Wrong-way links between S and T must never produce a path.
  ["B", "S"],
  ["T", "B"],
];
const pairStats: Record<string, { volume: number; count: number }> = {
  "S->A": { volume: 5, count: 2 },
  "A->T": { volume: 1000, count: 50_001 },
};

function rowsResult(rows: Record<string, unknown>[]) {
  return { command: "SELECT", oid: 0, rowCount: rows.length, fields: [], rows };
}

test("findAddressPaths returns directed paths with per-hop transfers", async (t) => {
  const calls: Array<{ text: string; values: unknown[] }> = [];
  t.mock.method(databasePool, "query", (async (text: string, values: unknown[]) => {
    calls.push({ text, values });
    if (text.includes("e.from_address = ac.address")) {
      const frontier = values[1] as string[];
      return rowsResult(
        transfers
          .filter(([from]) => frontier.includes(from))
          .map(([from, to]) => ({ from_address: from, to_address: to, total_volume: 1 })),
      );
    }
    if (text.includes("e.from_address = ac.counterparty")) {
      const frontier = values[1] as string[];
      return rowsResult(
        transfers
          .filter(([, to]) => frontier.includes(to))
          .map(([from, to]) => ({ from_address: from, to_address: to, total_volume: 1 })),
      );
    }
    if (text.includes("AS transaction_count")) {
      const froms = values[1] as string[];
      const tos = values[2] as string[];
      return rowsResult(
        froms.map((from, index) => {
          const stats = pairStats[`${from}->${tos[index]}`];
          return {
            from_address: from,
            to_address: tos[index],
            total_volume: String(stats.volume),
            transaction_count: String(Math.min(stats.count, Number(values[3]))),
          };
        }),
      );
    }
    if (text.includes("unnest") && text.includes("public.transactions")) {
      return rowsResult(
        (values[1] as string[]).map((from, index) => ({
          from_address: from,
          to_address: (values[2] as string[])[index],
          tx_hash: "TX_SMALL",
          event_index: 0,
          amount_normalized: "2.5",
          timestamp: new Date("2024-01-02T03:04:05Z"),
          block_height: "10",
        })),
      );
    }
    if (text.includes("t.from_address = $2")) {
      return rowsResult([
        {
          tx_hash: "TX_BUSY",
          event_index: 3,
          amount_normalized: "7",
          timestamp: new Date("2024-02-01T00:00:00Z"),
          block_height: "20",
        },
      ]);
    }
    throw new Error(`unexpected query: ${text}`);
  }) as never);

  const result = await findAddressPaths({
    tokenSymbol: "SOUL",
    fromAddress: "S",
    toAddress: "T",
    maxHops: 8,
    pathLimit: 20,
  });

  assert.deepEqual(result, {
    totalPaths: 1,
    truncated: false,
    items: [
      {
        nodePath: ["S", "A", "T"],
        hopCount: 2,
        totalVolume: 1005,
        bottleneckVolume: 5,
        hops: [
          {
            fromAddress: "S",
            toAddress: "A",
            totalVolume: 5,
            transactionCount: 2,
            transactionCountCapped: false,
            transactions: [
              {
                txHash: "TX_SMALL",
                eventIndex: 0,
                amount: 2.5,
                timestamp: "2024-01-02T03:04:05.000Z",
                blockHeight: 10,
              },
            ],
          },
          {
            fromAddress: "A",
            toAddress: "T",
            totalVolume: 1000,
            transactionCount: 50_000,
            transactionCountCapped: true,
            transactions: [
              {
                txHash: "TX_BUSY",
                eventIndex: 3,
                amount: 7,
                timestamp: "2024-02-01T00:00:00.000Z",
                blockHeight: 20,
              },
            ],
          },
        ],
      },
    ],
  });

  // Discovery stops once the backward search from T reaches the source.
  const frontierCalls = calls.filter((call) => call.text.includes("address_connections"));
  assert.deepEqual(
    frontierCalls.map((call) => call.values[1]),
    [["S"], ["T"], ["A"]],
  );
  assert.ok(
    calls.some(
      (call) =>
        call.text.includes("t.from_address = $2") &&
        call.values[1] === "A" &&
        call.values[2] === "T",
    ),
  );
});

test("getFullTokenGraph in max mode reads aggregated address_connections and falls back when empty", async (t) => {
  const seenSql: string[] = [];
  let emptyConnections = false;

  t.mock.method(databasePool, "query", (async (text: string) => {
    seenSql.push(text);
    if (text.includes("FROM public.address_connections")) {
      return rowsResult(
        emptyConnections
          ? []
          : [
              {
                from_address: "PA",
                to_address: "PB",
                amount_normalized: "420.5",
                transaction_count: "14",
              },
            ],
      );
    }
    if (text.includes("GROUP BY token_symbol, from_address, to_address")) {
      return rowsResult([
        {
          from_address: "PA",
          to_address: "PC",
          amount_normalized: "99",
          transaction_count: "3",
        },
      ]);
    }
    if (text.includes("FROM public.nodes")) {
      return rowsResult([
        {
          address: "PA",
          token_symbol: "KCAL",
          balance: "100",
          balance_normalized: "100",
          label: "Hub",
          label_type: "hub",
          label_source: "heuristic_rubric_v2",
          label_confidence: "0.95",
          metadata: null,
        },
      ]);
    }
    throw new Error(`unexpected query: ${text}`);
  }) as never);

  const primary = await getFullTokenGraph("KCAL", { edgeLimit: 0 });
  assert.equal(primary.edges.length, 1);
  assert.equal(primary.edges[0].id, "PA->PB");
  assert.deepEqual(primary.edges[0].metadata, {
    aggregated: true,
    transactionCount: 14,
  });
  assert.equal(primary.nodes[0].labelType, "hub");
  assert.ok(seenSql.some((s) => s.includes("address <= counterparty")));

  emptyConnections = true;
  const fallback = await getFullTokenGraph("KCAL", { edgeLimit: 0 });
  assert.equal(fallback.edges.length, 1);
  assert.equal(fallback.edges[0].id, "PA->PC");
  assert.equal(fallback.edges[0].metadata?.transactionCount, 3);
});

test("getAddressConnections returns directional sent/received breakdown per counterparty", async (t) => {
  let capturedSql = "";
  t.mock.method(databasePool, "query", (async (text: string) => {
    capturedSql = text;
    return rowsResult([
      {
        counterparty: "P2KDuMWNtP1LRwZee6nWu3gKypnAf8mSTBS5yzwAeLUiUyg",
        total_volume: "501000",
        transaction_count: 2,
        sent_volume: "0",
        received_volume: "501000",
        sent_count: 0,
        received_count: 2,
      },
      {
        counterparty: "P2K3pjd8RokaqxrDrYzE5Ff4p14rkmGjFadpULuJjDVBWkA",
        total_volume: "1641000",
        transaction_count: 4,
        sent_volume: "1641000",
        received_volume: "0",
        sent_count: 4,
        received_count: 0,
      },
    ]);
  }) as never);

  const connections = await getAddressConnections(
    "SOUL",
    "P2K5Ken3qn2jNVrhFHmjAEWGwX8deegJBAy8Kqo5Vsqtenz",
  );

  assert.match(capturedSql, /UNION ALL/i);
  assert.match(capturedSql, /COALESCE\(event_kind, 'transfer'\) = 'transfer'/);
  assert.deepEqual(connections, [
    {
      counterparty: "P2KDuMWNtP1LRwZee6nWu3gKypnAf8mSTBS5yzwAeLUiUyg",
      totalVolume: 501000,
      transactionCount: 2,
      sentVolume: 0,
      receivedVolume: 501000,
      sentCount: 0,
      receivedCount: 2,
    },
    {
      counterparty: "P2K3pjd8RokaqxrDrYzE5Ff4p14rkmGjFadpULuJjDVBWkA",
      totalVolume: 1641000,
      transactionCount: 4,
      sentVolume: 1641000,
      receivedVolume: 0,
      sentCount: 4,
      receivedCount: 0,
    },
  ]);
});

test("getAddressSubgraph depth=2 short-circuits when hop-1 saturates edgeLimit", async (t) => {
  const calls: string[] = [];
  t.mock.method(databasePool, "query", (async (text: string) => {
    calls.push(text);
    if (text.includes("FROM public.nodes")) {
      return rowsResult([
        {
          address: "PROOT_SAT",
          token_symbol: "TESTSAT",
          balance: "500",
          balance_normalized: "500",
          label: "Root",
          label_type: "hub",
          label_source: "manual",
          label_confidence: "1",
          metadata: null,
        },
        {
          address: "PEER_1",
          token_symbol: "TESTSAT",
          balance: "100",
          balance_normalized: "100",
          label: null,
          label_type: null,
          label_source: null,
          label_confidence: null,
          metadata: null,
        },
      ]);
    }
    return rowsResult([
      {
        id: "1",
        token_symbol: "TESTSAT",
        from_address: "PROOT_SAT",
        to_address: "PEER_1",
        amount: "10",
        amount_normalized: "10",
        tx_hash: "0x1",
        event_index: 0,
      },
      {
        id: "2",
        token_symbol: "TESTSAT",
        from_address: "PEER_1",
        to_address: "PROOT_SAT",
        amount: "5",
        amount_normalized: "5",
        tx_hash: "0x2",
        event_index: 0,
      },
    ]);
  }) as never);

  const result = await getAddressSubgraph("TESTSAT", "PROOT_SAT", 2, 2);
  assert.equal(result.edges.length, 2);
  assert.equal(calls.length, 2);
  assert.ok(!calls.some((sql) => sql.includes("WITH RECURSIVE")));
  assert.ok(!calls.some((sql) => sql.includes("ANY($2::text[])") && sql.includes("public.edges")));
});

test("getAddressSubgraph depth=2 expands unique frontier addresses and deduplicates hop-1 edges", async (t) => {
  const queries: Array<{ text: string; values: unknown[] }> = [];
  t.mock.method(databasePool, "query", (async (text: string, values: unknown[]) => {
    queries.push({ text, values });
    if (text.includes("from_address = $2")) {
      return rowsResult([
        {
          id: "10",
          token_symbol: "TESTHOP",
          from_address: "PROOT_HOP",
          to_address: "PEER_A",
          amount: "50",
          amount_normalized: "50",
          tx_hash: "0x10",
          event_index: 0,
        },
        {
          id: "11",
          token_symbol: "TESTHOP",
          from_address: "PEER_B",
          to_address: "PROOT_HOP",
          amount: "20",
          amount_normalized: "20",
          tx_hash: "0x11",
          event_index: 0,
        },
      ]);
    }
    if (text.includes("from_address = ANY($2::text[])")) {
      return rowsResult([
        // Duplicate hop-1 edge must be ignored cleanly
        {
          id: "10",
          token_symbol: "TESTHOP",
          from_address: "PROOT_HOP",
          to_address: "PEER_A",
          amount: "50",
          amount_normalized: "50",
          tx_hash: "0x10",
          event_index: 0,
        },
        {
          id: "12",
          token_symbol: "TESTHOP",
          from_address: "PEER_A",
          to_address: "PEER_C",
          amount: "15",
          amount_normalized: "15",
          tx_hash: "0x12",
          event_index: 0,
        },
      ]);
    }
    if (text.includes("FROM public.nodes")) {
      return rowsResult([
        {
          address: "PROOT_HOP",
          token_symbol: "TESTHOP",
          balance: "500",
          balance_normalized: "500",
          label: "Root",
          label_type: "hub",
          label_source: "manual",
          label_confidence: "1",
          metadata: null,
        },
      ]);
    }
    throw new Error(`unexpected query: ${text}`);
  }) as never);

  const result = await getAddressSubgraph("TESTHOP", "PROOT_HOP", 2, 5);
  assert.deepEqual(
    result.edges.map((e) => e.id),
    ["10", "11", "12"],
  );
  const hop2Query = queries.find((q) => q.text.includes("ANY($2::text[])") && q.text.includes("public.edges"));
  assert.ok(hop2Query);
  assert.deepEqual(hop2Query.values[1], ["PEER_A", "PEER_B"]);
});
