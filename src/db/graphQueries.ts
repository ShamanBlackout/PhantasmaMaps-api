import {
  type TopHoldersResult,
  type GraphEdgeRecord,
  type GraphNodeRecord,
  CHAIN_SYNC_TOKEN,
  type TokenMetadataRecord,
  type AddressSubgraphResult,
} from "../phantasma.types";
import { type QueryResultRow } from "pg";
import { apiConfig } from "../phantasma.config";
import { databasePool, queryReadWithRetry } from "./connection";
import {
  extractOnChainTokenIcon,
  mapGraphEdgeRow,
  mapGraphNodeRow,
  mapTokenMetadataRow,
  normalizeRawAmount,
} from "./rowMappers";
import {
  type DirectedTraceEdge,
  type TracePairStats,
  type TracePathHopTransaction,
  type TracePathItem,
  type TracePathSearchResult,
  enumerateDirectedPaths,
  listPathHops,
  rankTracePaths,
  selectRankingCandidates,
  tracePairKey,
} from "./tracePathSearch";

export async function getTopHolders(
  tokenSymbol: string,
  limit: number,
): Promise<TopHoldersResult> {
  const result = await databasePool.query<{
    address: string;
    net_balance: string;
  }>(
    `WITH node_balances AS (
       SELECT address,
              balance AS net_balance
         FROM public.nodes
        WHERE token_symbol = $1
          AND balance IS NOT NULL
          AND balance > 0
     ),
     tx_net_balances AS (
       SELECT address,
              SUM(received) - SUM(sent) AS net_balance
         FROM (
           SELECT to_address AS address,
                  COALESCE(SUM(amount), 0) AS received,
                  0::numeric               AS sent
             FROM public.transactions
            WHERE token_symbol = $1
            GROUP BY to_address
           UNION ALL
           SELECT from_address AS address,
                  0::numeric             AS received,
                  COALESCE(SUM(amount), 0) AS sent
             FROM public.transactions
            WHERE token_symbol = $1
            GROUP BY from_address
         ) t
        GROUP BY address
       HAVING SUM(received) - SUM(sent) > 0
     )
     SELECT address,
            net_balance
       FROM (
         SELECT *
           FROM node_balances
         UNION ALL
         SELECT *
           FROM tx_net_balances
          WHERE NOT EXISTS (SELECT 1 FROM node_balances)
       ) holders
      ORDER BY net_balance DESC
      LIMIT $2`,
    [tokenSymbol, limit],
  );

  return {
    tokenSymbol,
    limit,
    items: result.rows.map((row) => ({
      address: row.address,
      tokenSymbol,
      netBalance: String(row.net_balance),
    })),
  };
}

async function getTopHolderGraphNodes(
  tokenSymbol: string,
  limit: number,
): Promise<GraphNodeRecord[]> {
  const result = await databasePool.query<{
    address: string;
    balance: string;
    balance_normalized: string | null;
    label: string | null;
    label_type: string | null;
    label_source: string | null;
    label_confidence: string | null;
    metadata: Record<string, unknown> | null;
    decimals: number | null;
  }>(
    `WITH node_balances AS (
       SELECT address,
              balance AS net_balance,
              balance_normalized,
              label,
              label_type,
              label_source,
              label_confidence,
              metadata
         FROM public.nodes
        WHERE token_symbol = $1
          AND balance IS NOT NULL
          AND balance > 0
     ),
     tx_net_balances AS (
       SELECT address,
              SUM(received) - SUM(sent) AS net_balance
         FROM (
           SELECT to_address AS address,
                  COALESCE(SUM(amount), 0) AS received,
                  0::numeric AS sent
             FROM public.transactions
            WHERE token_symbol = $1
            GROUP BY to_address
           UNION ALL
           SELECT from_address AS address,
                  0::numeric AS received,
                  COALESCE(SUM(amount), 0) AS sent
             FROM public.transactions
            WHERE token_symbol = $1
            GROUP BY from_address
         ) t
        GROUP BY address
       HAVING SUM(received) - SUM(sent) > 0
     ),
     holders AS (
       SELECT address,
              net_balance,
              balance_normalized,
              label,
              label_type,
              label_source,
              label_confidence,
              metadata
         FROM node_balances
       UNION ALL
       SELECT address,
              net_balance,
              NULL::numeric AS balance_normalized,
              NULL::text AS label,
              NULL::text AS label_type,
              NULL::text AS label_source,
              NULL::numeric AS label_confidence,
              NULL::jsonb AS metadata
         FROM tx_net_balances
        WHERE NOT EXISTS (SELECT 1 FROM node_balances)
     )
     SELECT holders.address,
            holders.net_balance::text AS balance,
            holders.balance_normalized::text AS balance_normalized,
            holders.label,
            holders.label_type,
            holders.label_source,
            holders.label_confidence::text AS label_confidence,
            holders.metadata,
            tm.decimals
       FROM holders
      LEFT JOIN public.token_metadata tm
         ON tm.token_symbol = $1
      ORDER BY holders.net_balance DESC
      LIMIT $2`,
    [tokenSymbol, limit],
  );

  return result.rows.map((row) => ({
    address: String(row.address),
    tokenSymbol,
    balance: String(row.balance),
    balanceNormalized:
      row.balance_normalized !== null
        ? String(row.balance_normalized)
        : normalizeRawAmount(String(row.balance), Number(row.decimals ?? 0)),
    label: row.label === null ? null : String(row.label),
    labelType: row.label_type === null ? null : String(row.label_type),
    labelSource: row.label_source === null ? null : String(row.label_source),
    labelConfidence:
      row.label_confidence === null || row.label_confidence === undefined
        ? null
        : Number(row.label_confidence),
    metadata: (row.metadata as Record<string, unknown> | null) ?? null,
  }));
}

export async function getAvailableTokens(): Promise<string[]> {
  const result = await queryReadWithRetry<{ token_symbol: string }>(
    `SELECT DISTINCT token_symbol
      FROM public.transactions
      WHERE token_symbol <> $1
      ORDER BY token_symbol ASC`,
    [CHAIN_SYNC_TOKEN],
    "get_available_tokens",
  );

  return result.rows.map((row) => row.token_symbol);
}

export async function getTokenMetadata(
  tokenSymbol: string,
): Promise<TokenMetadataRecord | null> {
  const result = await queryReadWithRetry(
    `SELECT token_symbol,
            name,
            decimals,
            (
              SELECT COUNT(1)
                FROM public.nodes
               WHERE token_symbol = tm.token_symbol
                 AND COALESCE(balance, 0) > 0
            )::bigint AS holder_count,
            current_supply_raw,
            current_supply_normalized,
            max_supply_raw,
            max_supply_normalized,
            flags,
            metadata,
            updated_at
      FROM public.token_metadata tm
      WHERE token_symbol = $1`,
    [tokenSymbol],
    "get_token_metadata",
  );

  if (result.rowCount === 0) {
    return null;
  }

  return mapTokenMetadataRow(result.rows[0]);
}

export async function getAvailableTokenIconSymbols(): Promise<string[]> {
  const result = await queryReadWithRetry<{
    token_symbol: string;
    metadata: Record<string, unknown> | null;
  }>(
    `SELECT token_symbol, metadata
       FROM public.token_metadata
      WHERE metadata IS NOT NULL
        AND (
          metadata::text ILIKE '%"icon"%'
          OR metadata::text ILIKE '%"logo"%'
          OR metadata::text ILIKE '%"image"%'
          OR metadata::text ILIKE '%"img"%'
        )
      ORDER BY token_symbol ASC`,
    [],
    "get_available_token_icon_symbols",
  );

  const symbols: string[] = [];
  for (const row of result.rows) {
    if (extractOnChainTokenIcon(row.metadata ?? null)) {
      symbols.push(String(row.token_symbol).trim().toUpperCase());
    }
  }
  return [...new Set(symbols)];
}

export async function getTokenIcon(
  tokenSymbol: string,
): Promise<string | null> {
  const result = await queryReadWithRetry<{
    metadata: Record<string, unknown> | null;
  }>(
    `SELECT metadata
       FROM public.token_metadata
      WHERE token_symbol = $1
      LIMIT 1`,
    [tokenSymbol],
    "get_token_icon",
  );

  if (result.rowCount === 0) {
    return null;
  }

  return extractOnChainTokenIcon(result.rows[0]?.metadata ?? null);
}

export async function getFullTokenGraph(
  tokenSymbol: string,
  options: { includeTopHoldersLimit?: number; edgeLimit?: number } = {},
): Promise<AddressSubgraphResult> {
  const includeTopHoldersLimit = Math.max(
    0,
    Math.floor(Number(options.includeTopHoldersLimit ?? 0) || 0),
  );
  const edgeLimit = Number.isFinite(Number(options.edgeLimit))
    ? Math.max(0, Math.floor(Number(options.edgeLimit) || 0))
    : 0;

  if (edgeLimit === 0) {
    const connectionsResult = await queryReadWithRetry<{
      from_address: string;
      to_address: string;
      amount_normalized: string | null;
      transaction_count: string | number;
    }>(
      `SELECT address AS from_address,
              counterparty AS to_address,
              total_volume AS amount_normalized,
              transaction_count
         FROM public.address_connections
        WHERE token_symbol = $1
          AND address <= counterparty
        ORDER BY total_volume DESC, address ASC, counterparty ASC`,
      [tokenSymbol],
      "get_full_token_graph_connections",
    );

    const aggregatedRows =
      connectionsResult.rows.length > 0
        ? connectionsResult.rows
        : (
            await queryReadWithRetry<{
              from_address: string;
              to_address: string;
              amount_normalized: string | null;
              transaction_count: string | number;
            }>(
              `SELECT from_address,
                      to_address,
                      SUM(amount_normalized) AS amount_normalized,
                      COUNT(*)::integer AS transaction_count
                 FROM public.edges
                WHERE token_symbol = $1
                GROUP BY token_symbol, from_address, to_address
                ORDER BY SUM(amount_normalized) DESC NULLS LAST, from_address ASC, to_address ASC
                LIMIT 25000`,
              [tokenSymbol],
              "get_full_token_graph_aggregated_edges",
            )
          ).rows;

    const edges: GraphEdgeRecord[] = aggregatedRows.map((row) => {
      const fromAddress = String(row.from_address);
      const toAddress = String(row.to_address);
      const transactionCount = Math.max(
        1,
        Number(row.transaction_count ?? 1) || 1,
      );

      return {
        id: `${fromAddress}->${toAddress}`,
        tokenSymbol,
        fromAddress,
        toAddress,
        amount: null,
        amountNormalized:
          row.amount_normalized === null || row.amount_normalized === undefined
            ? "0"
            : String(row.amount_normalized),
        txHash: "",
        eventIndex: 0,
        metadata: {
          aggregated: true,
          transactionCount,
        },
      };
    });

    const addressSet = new Set<string>();
    for (const edge of edges) {
      addressSet.add(edge.fromAddress);
      addressSet.add(edge.toAddress);
    }

    const nodesResult = await queryReadWithRetry(
      `SELECT address, token_symbol, balance, balance_normalized, label, label_type, label_source, label_confidence, metadata
         FROM public.nodes
        WHERE token_symbol = $1
          AND (
            COALESCE(balance, 0) > 0
            OR (cardinality($2::text[]) > 0 AND address = ANY($2::text[]))
          )
        ORDER BY COALESCE(balance_normalized, 0) DESC, address ASC`,
      [tokenSymbol, [...addressSet]],
      "get_full_token_graph_max_nodes",
    );

    const nodes = nodesResult.rows.map(mapGraphNodeRow);
    return {
      tokenSymbol,
      rootAddress: "",
      depth: 0,
      nodes,
      edges,
    };
  }

  const edgesQuery = {
    text: `SELECT id, token_symbol, from_address, to_address, amount, amount_normalized, tx_hash, event_index
             FROM public.edges
            WHERE token_symbol = $1
            ORDER BY id ASC
            LIMIT $2`,
    values: [tokenSymbol, edgeLimit],
  };
  const edgesResult = await queryReadWithRetry(
    edgesQuery.text,
    edgesQuery.values,
    "get_full_token_graph_edges",
  );

  const edges = edgesResult.rows.map(mapGraphEdgeRow);
  const addressSet = new Set<string>();

  for (const edge of edges) {
    addressSet.add(edge.fromAddress);
    addressSet.add(edge.toAddress);
  }

  const nodesResult = addressSet.size
    ? await queryReadWithRetry(
        `SELECT address, token_symbol, balance, balance_normalized, label, label_type, label_source, label_confidence, metadata
           FROM public.nodes
          WHERE token_symbol = $1
            AND address = ANY($2::text[])
          ORDER BY address ASC`,
        [tokenSymbol, [...addressSet]],
        "get_full_token_graph_nodes",
      )
    : { rows: [] as QueryResultRow[] };

  const nodes = nodesResult.rows.map(mapGraphNodeRow);

  if (includeTopHoldersLimit > 0) {
    const topHolderNodes = await getTopHolderGraphNodes(
      tokenSymbol,
      includeTopHoldersLimit,
    );
    const nodeMap = new Map(nodes.map((node) => [node.address, node]));

    for (const node of topHolderNodes) {
      if (!nodeMap.has(node.address)) {
        nodeMap.set(node.address, node);
      }
    }

    return {
      tokenSymbol,
      rootAddress: "",
      depth: 0,
      nodes: [...nodeMap.values()],
      edges,
    };
  }

  return {
    tokenSymbol,
    rootAddress: "",
    depth: 0,
    nodes,
    edges,
  };
}

// LRU-style fixed-size cache for address subgraph traversal results.
// The recursive CTE is the most CPU-intensive query; memoizing it for
// 60 seconds eliminates re-computation for repeated or concurrent requests
// for the same address (e.g., multiple users viewing the same whale wallet).
const SUBGRAPH_CACHE_MAX = 200;
const SUBGRAPH_CACHE_TTL_MS = 60_000;
const subgraphCache = new Map<
  string,
  { result: AddressSubgraphResult; expiresAt: number }
>();

function subgraphCacheGet(key: string): AddressSubgraphResult | null {
  const entry = subgraphCache.get(key);
  if (!entry) return null;
  if (Date.now() > entry.expiresAt) {
    subgraphCache.delete(key);
    return null;
  }
  return entry.result;
}

function subgraphCacheSet(key: string, result: AddressSubgraphResult): void {
  // Evict oldest entry when at capacity
  if (subgraphCache.size >= SUBGRAPH_CACHE_MAX) {
    subgraphCache.delete(subgraphCache.keys().next().value!);
  }
  subgraphCache.set(key, {
    result,
    expiresAt: Date.now() + SUBGRAPH_CACHE_TTL_MS,
  });
}

const SUBGRAPH_MAX_FRONTIER_ADDRESSES = 200;

function collectUniqueSubgraphEdges(
  rows: QueryResultRow[],
  edgeLimit: number,
  edges: GraphEdgeRecord[],
  seenEdgeIds: Set<string>,
  seenTxEvents: Set<string>,
): GraphEdgeRecord[] {
  const addedEdges: GraphEdgeRecord[] = [];
  for (const row of rows) {
    if (edges.length >= edgeLimit) break;
    const edge = mapGraphEdgeRow(row);
    const txEventKey = `${edge.txHash}:${edge.eventIndex}`;
    if (seenEdgeIds.has(edge.id) || seenTxEvents.has(txEventKey)) {
      continue;
    }
    seenEdgeIds.add(edge.id);
    seenTxEvents.add(txEventKey);
    edges.push(edge);
    addedEdges.push(edge);
  }
  return addedEdges;
}

export async function getAddressSubgraph(
  tokenSymbol: string,
  rootAddress: string,
  requestedDepth: number,
  requestedEdgeLimit: number,
): Promise<AddressSubgraphResult> {
  const depth = Math.min(
    Math.max(requestedDepth, 1),
    apiConfig.graphHardMaxDepth,
  );
  const edgeLimit = Math.min(
    Math.max(requestedEdgeLimit, 1),
    apiConfig.graphMaxEdgesPerRequest,
  );

  const cacheKey = `${tokenSymbol}:${rootAddress}:${depth}:${edgeLimit}`;
  const cached = subgraphCacheGet(cacheKey);
  if (cached) return cached;

  const hop1Result = await queryReadWithRetry(
    `SELECT id,
            token_symbol,
            from_address,
            to_address,
            amount,
            amount_normalized,
            tx_hash,
            event_index
       FROM (
         (
           SELECT id,
                  token_symbol,
                  from_address,
                  to_address,
                  amount,
                  amount_normalized,
                  tx_hash,
                  event_index
             FROM public.edges
            WHERE token_symbol = $1
              AND from_address = $2
            ORDER BY amount_normalized DESC, id ASC
            LIMIT $3
         )
         UNION
         (
           SELECT id,
                  token_symbol,
                  from_address,
                  to_address,
                  amount,
                  amount_normalized,
                  tx_hash,
                  event_index
             FROM public.edges
            WHERE token_symbol = $1
              AND to_address = $2
            ORDER BY amount_normalized DESC, id ASC
            LIMIT $3
         )
       ) merged
      ORDER BY amount_normalized DESC, id ASC
      LIMIT $3`,
    [tokenSymbol, rootAddress, edgeLimit],
    "get_address_subgraph_edges_depth1",
  );

  const edges: GraphEdgeRecord[] = [];
  const seenEdgeIds = new Set<string>();
  const seenTxEvents = new Set<string>();
  let lastHopEdges = collectUniqueSubgraphEdges(
    hop1Result.rows,
    edgeLimit,
    edges,
    seenEdgeIds,
    seenTxEvents,
  );

  const visitedAddresses = new Set<string>([rootAddress]);

  for (
    let currentHop = 1;
    currentHop < depth && edges.length < edgeLimit;
    currentHop += 1
  ) {
    const frontierVolume = new Map<string, number>();
    for (const edge of lastHopEdges) {
      const weight = Number(edge.amountNormalized) || 0;
      if (!visitedAddresses.has(edge.fromAddress)) {
        frontierVolume.set(
          edge.fromAddress,
          (frontierVolume.get(edge.fromAddress) || 0) + weight,
        );
      }
      if (!visitedAddresses.has(edge.toAddress)) {
        frontierVolume.set(
          edge.toAddress,
          (frontierVolume.get(edge.toAddress) || 0) + weight,
        );
      }
    }

    const frontierAddresses = [...frontierVolume.entries()]
      .sort((a, b) => b[1] - a[1])
      .slice(0, SUBGRAPH_MAX_FRONTIER_ADDRESSES)
      .map(([addr]) => addr);

    if (!frontierAddresses.length) break;
    for (const addr of frontierAddresses) {
      visitedAddresses.add(addr);
    }

    const remaining = edgeLimit - edges.length;
    const fetchLimit = Math.min(
      apiConfig.graphMaxEdgesPerRequest,
      remaining + edges.length,
    );

    const hopResult = await queryReadWithRetry(
      `SELECT id,
              token_symbol,
              from_address,
              to_address,
              amount,
              amount_normalized,
              tx_hash,
              event_index
         FROM (
           (
             SELECT id,
                    token_symbol,
                    from_address,
                    to_address,
                    amount,
                    amount_normalized,
                    tx_hash,
                    event_index
               FROM public.edges
              WHERE token_symbol = $1
                AND from_address = ANY($2::text[])
              ORDER BY amount_normalized DESC, id ASC
              LIMIT $3
           )
           UNION
           (
             SELECT id,
                    token_symbol,
                    from_address,
                    to_address,
                    amount,
                    amount_normalized,
                    tx_hash,
                    event_index
               FROM public.edges
              WHERE token_symbol = $1
                AND to_address = ANY($2::text[])
              ORDER BY amount_normalized DESC, id ASC
              LIMIT $3
           )
         ) merged
        ORDER BY amount_normalized DESC, id ASC
        LIMIT $3`,
      [tokenSymbol, frontierAddresses, fetchLimit],
      "get_address_subgraph_edges_hop",
    );

    lastHopEdges = collectUniqueSubgraphEdges(
      hopResult.rows,
      edgeLimit,
      edges,
      seenEdgeIds,
      seenTxEvents,
    );
    if (!lastHopEdges.length) break;
  }

  const addressSet = new Set<string>([rootAddress]);

  for (const edge of edges) {
    addressSet.add(edge.fromAddress);
    addressSet.add(edge.toAddress);
  }

  const nodesResult = await queryReadWithRetry(
    `SELECT address, token_symbol, balance, balance_normalized, label, label_type, label_source, label_confidence, metadata
      FROM public.nodes
      WHERE token_symbol = $1
        AND address = ANY($2::text[])
      ORDER BY address ASC`,
    [tokenSymbol, [...addressSet]],
    "get_address_subgraph_nodes",
  );

  const subgraphResult = {
    tokenSymbol,
    rootAddress,
    depth,
    nodes: nodesResult.rows.map(mapGraphNodeRow),
    edges,
  };

  subgraphCacheSet(cacheKey, subgraphResult);
  return subgraphResult;
}

export type AddressActivityPoint = {
  date: string;
  txCount: number;
  volume: number;
  incomingTxCount: number;
  outgoingTxCount: number;
  incomingVolume: number;
  outgoingVolume: number;
  netFlow: number;
};

export async function getAddressActivity(
  tokenSymbol: string,
  address: string,
  days: number,
): Promise<AddressActivityPoint[]> {
  const safeDays = Math.max(1, Math.min(365, Math.floor(Number(days) || 30)));
  const rollupResult = await queryReadWithRetry<{
    date: string;
    tx_count: string | number;
    volume: string | number;
    incoming_tx_count: string | number;
    outgoing_tx_count: string | number;
    incoming_volume: string | number;
    outgoing_volume: string | number;
    net_flow: string | number;
  }>(
    `SELECT
       bucket_date::text AS date,
       (COALESCE(incoming_tx_count, 0) + COALESCE(outgoing_tx_count, 0))::integer AS tx_count,
       (COALESCE(incoming_volume, 0::numeric) + COALESCE(outgoing_volume, 0::numeric))::double precision AS volume,
       COALESCE(incoming_tx_count, 0)::integer AS incoming_tx_count,
       COALESCE(outgoing_tx_count, 0)::integer AS outgoing_tx_count,
       COALESCE(incoming_volume, 0::numeric)::double precision AS incoming_volume,
       COALESCE(outgoing_volume, 0::numeric)::double precision AS outgoing_volume,
       COALESCE(net_flow, 0::numeric)::double precision AS net_flow
     FROM public.wallet_daily_activity
     WHERE token_symbol = $1
       AND address = $2
       AND bucket_date >= ((NOW() AT TIME ZONE 'UTC')::date - ($3::integer - 1))
     ORDER BY bucket_date ASC`,
    [tokenSymbol, address, safeDays],
    "get_address_activity_rollup",
  );

  if (rollupResult.rows.length > 0) {
    return rollupResult.rows.map((row) => ({
      date: String(row.date),
      txCount: Number(row.tx_count ?? 0),
      volume: Number(row.volume ?? 0),
      incomingTxCount: Number(row.incoming_tx_count ?? 0),
      outgoingTxCount: Number(row.outgoing_tx_count ?? 0),
      incomingVolume: Number(row.incoming_volume ?? 0),
      outgoingVolume: Number(row.outgoing_volume ?? 0),
      netFlow: Number(row.net_flow ?? 0),
    }));
  }

  const fallbackResult = await queryReadWithRetry<{
    date: string;
    tx_count: string | number;
    volume: string | number;
    incoming_tx_count: string | number;
    outgoing_tx_count: string | number;
    incoming_volume: string | number;
    outgoing_volume: string | number;
    net_flow: string | number;
  }>(
    `WITH scoped AS (
       SELECT
         date_trunc('day', timestamp AT TIME ZONE 'UTC')::date AS bucket_date,
         COALESCE(event_kind, 'transfer') AS event_kind,
         from_address,
         to_address,
         COALESCE(amount_normalized, 0::numeric) AS amount_normalized
       FROM public.transactions
       WHERE token_symbol = $1
         AND (from_address = $2 OR to_address = $2)
         AND COALESCE(event_kind, 'transfer') <> 'gas_fee'
         AND timestamp >= ((NOW() AT TIME ZONE 'UTC')::date - ($3::integer - 1))::timestamp AT TIME ZONE 'UTC'
     )
     SELECT
       bucket_date::text AS date,
       COUNT(*)::integer AS tx_count,
       COALESCE(SUM(amount_normalized), 0::numeric)::double precision AS volume,
       COUNT(*) FILTER (
         WHERE to_address = $2
           AND (
             event_kind = 'mint'
             OR (event_kind = 'transfer' AND from_address IS DISTINCT FROM to_address)
           )
       )::integer AS incoming_tx_count,
       COUNT(*) FILTER (
         WHERE from_address = $2
           AND (
             event_kind = 'burn'
             OR (event_kind = 'transfer' AND from_address IS DISTINCT FROM to_address)
           )
       )::integer AS outgoing_tx_count,
       COALESCE(SUM(
         CASE
           WHEN to_address = $2
             AND (
               event_kind = 'mint'
               OR (event_kind = 'transfer' AND from_address IS DISTINCT FROM to_address)
             )
           THEN amount_normalized
           ELSE 0::numeric
         END
       ), 0::numeric)::double precision AS incoming_volume,
       COALESCE(SUM(
         CASE
           WHEN from_address = $2
             AND (
               event_kind = 'burn'
               OR (event_kind = 'transfer' AND from_address IS DISTINCT FROM to_address)
             )
           THEN amount_normalized
           ELSE 0::numeric
         END
       ), 0::numeric)::double precision AS outgoing_volume,
       COALESCE(SUM(
         CASE
           WHEN to_address = $2
             AND (
               event_kind = 'mint'
               OR (event_kind = 'transfer' AND from_address IS DISTINCT FROM to_address)
             )
           THEN amount_normalized
           WHEN from_address = $2
             AND (
               event_kind = 'burn'
               OR (event_kind = 'transfer' AND from_address IS DISTINCT FROM to_address)
             )
           THEN -amount_normalized
           ELSE 0::numeric
         END
       ), 0::numeric)::double precision AS net_flow
     FROM scoped
     GROUP BY bucket_date
     ORDER BY bucket_date ASC`,
    [tokenSymbol, address, safeDays],
    "get_address_activity",
  );

  return fallbackResult.rows.map((row) => ({
    date: String(row.date),
    txCount: Number(row.tx_count ?? 0),
    volume: Number(row.volume ?? 0),
    incomingTxCount: Number(row.incoming_tx_count ?? 0),
    outgoingTxCount: Number(row.outgoing_tx_count ?? 0),
    incomingVolume: Number(row.incoming_volume ?? 0),
    outgoingVolume: Number(row.outgoing_volume ?? 0),
    netFlow: Number(row.net_flow ?? 0),
  }));
}

export async function getAddressConnections(
  tokenSymbol: string,
  address: string,
): Promise<
  Array<{
    counterparty: string;
    totalVolume: number;
    transactionCount: number;
    sentVolume: number;
    receivedVolume: number;
    sentCount: number;
    receivedCount: number;
  }>
> {
  const result = await queryReadWithRetry(
    `WITH tx_dir AS (
       SELECT
         counterparty,
         COALESCE(SUM(sent_volume), 0::numeric) AS sent_volume,
         COALESCE(SUM(received_volume), 0::numeric) AS received_volume,
         SUM(sent_count)::integer AS sent_count,
         SUM(received_count)::integer AS received_count
       FROM (
         SELECT
           to_address AS counterparty,
           COALESCE(amount_normalized, 0::numeric) AS sent_volume,
           0::numeric AS received_volume,
           1 AS sent_count,
           0 AS received_count
         FROM public.transactions
         WHERE token_symbol = $1
           AND from_address = $2
           AND COALESCE(event_kind, 'transfer') = 'transfer'
           AND from_address IS DISTINCT FROM to_address
         UNION ALL
         SELECT
           from_address AS counterparty,
           0::numeric AS sent_volume,
           COALESCE(amount_normalized, 0::numeric) AS received_volume,
           0 AS sent_count,
           1 AS received_count
         FROM public.transactions
         WHERE token_symbol = $1
           AND to_address = $2
           AND COALESCE(event_kind, 'transfer') = 'transfer'
           AND from_address IS DISTINCT FROM to_address
       ) directional
       GROUP BY counterparty
     )
     SELECT
       ac.counterparty,
       ac.total_volume,
       ac.transaction_count,
       COALESCE(td.sent_volume, 0::numeric) AS sent_volume,
       COALESCE(td.received_volume, 0::numeric) AS received_volume,
       COALESCE(td.sent_count, 0) AS sent_count,
       COALESCE(td.received_count, 0) AS received_count
     FROM public.address_connections ac
     LEFT JOIN tx_dir td
       ON td.counterparty = ac.counterparty
     WHERE ac.token_symbol = $1
       AND ac.address = $2
     ORDER BY ac.total_volume DESC`,
    [tokenSymbol, address],
    "get_address_connections",
  );

  return result.rows.map((row) => ({
    counterparty: String(row.counterparty),
    totalVolume: Number(row.total_volume) || 0,
    transactionCount: Number(row.transaction_count) || 0,
    sentVolume: Number(row.sent_volume) || 0,
    receivedVolume: Number(row.received_volume) || 0,
    sentCount: Number(row.sent_count) || 0,
    receivedCount: Number(row.received_count) || 0,
  }));
}

const TRACE_DISCOVERY_EDGE_BUDGET = 100_000;
const TRACE_MIN_CANDIDATE_PATHS = 500;
const TRACE_SEARCH_STEP_BUDGET = 2_000_000;
const TRACE_HOP_STATS_ROW_CAP = 50_000;
const TRACE_HOP_RECENT_TRANSFERS = 5;
const TRACE_HOP_BATCH_SORT_MAX_ROWS = 10_000;

const TRACE_FORWARD_FRONTIER_SQL = `SELECT ac.address AS from_address,
          ac.counterparty AS to_address,
          ac.total_volume
     FROM public.address_connections ac
    WHERE ac.token_symbol = $1
      AND ac.address = ANY($2::text[])
      AND ac.address <> ac.counterparty
      AND EXISTS (
        SELECT 1 FROM public.edges e
         WHERE e.token_symbol = $1
           AND e.from_address = ac.address
           AND e.to_address = ac.counterparty
      )`;

const TRACE_BACKWARD_FRONTIER_SQL = `SELECT ac.counterparty AS from_address,
          ac.address AS to_address,
          ac.total_volume
     FROM public.address_connections ac
    WHERE ac.token_symbol = $1
      AND ac.address = ANY($2::text[])
      AND ac.address <> ac.counterparty
      AND EXISTS (
        SELECT 1 FROM public.edges e
         WHERE e.token_symbol = $1
           AND e.from_address = ac.counterparty
           AND e.to_address = ac.address
      )`;

type TracePair = { fromAddress: string; toAddress: string };

function uniqueTracePairs(paths: readonly string[][]): TracePair[] {
  const pairs = new Map<string, TracePair>();
  for (const nodePath of paths) {
    for (const hop of listPathHops(nodePath)) {
      pairs.set(tracePairKey(hop.fromAddress, hop.toAddress), hop);
    }
  }
  return [...pairs.values()];
}

/**
 * Loads every directed transfer edge that can lie on a Source -> Destination
 * path of at most `maxHops` hops. The search grows a forward ball around the
 * source (outgoing transfers) and a backward ball around the destination
 * (incoming transfers), always expanding the smaller frontier, until the two
 * radii add up to `maxHops`. Any hop i of such a path then has its sender
 * inside the forward radius or its receiver inside the backward radius.
 */
async function discoverDirectedTraceEdges(options: {
  tokenSymbol: string;
  fromAddress: string;
  toAddress: string;
  maxHops: number;
}): Promise<{ edges: DirectedTraceEdge[]; truncated: boolean }> {
  const { tokenSymbol, fromAddress, toAddress, maxHops } = options;
  const edges = new Map<string, DirectedTraceEdge>();
  const forwardSeen = new Set<string>([fromAddress]);
  const backwardSeen = new Set<string>([toAddress]);
  let forwardFrontier = [fromAddress];
  let backwardFrontier = [toAddress];
  let forwardDepth = 0;
  let backwardDepth = 0;
  let truncated = false;

  while (
    forwardDepth + backwardDepth < maxHops &&
    forwardFrontier.length > 0 &&
    backwardFrontier.length > 0
  ) {
    const expandForward = forwardFrontier.length <= backwardFrontier.length;
    const result = await queryReadWithRetry<{
      from_address: string;
      to_address: string;
      total_volume: string | number | null;
    }>(
      expandForward ? TRACE_FORWARD_FRONTIER_SQL : TRACE_BACKWARD_FRONTIER_SQL,
      [tokenSymbol, expandForward ? forwardFrontier : backwardFrontier],
      expandForward
        ? "find_address_paths_forward_frontier"
        : "find_address_paths_backward_frontier",
    );

    const seen = expandForward ? forwardSeen : backwardSeen;
    const blocked = expandForward ? toAddress : fromAddress;
    const nextFrontier: string[] = [];
    for (const row of result.rows) {
      const edgeFrom = String(row.from_address || "").trim();
      const edgeTo = String(row.to_address || "").trim();
      if (!edgeFrom || !edgeTo || edgeFrom === edgeTo) continue;

      edges.set(tracePairKey(edgeFrom, edgeTo), {
        fromAddress: edgeFrom,
        toAddress: edgeTo,
        weight: Number(row.total_volume) || 0,
      });

      const neighbor = expandForward ? edgeTo : edgeFrom;
      if (seen.has(neighbor)) continue;
      seen.add(neighbor);
      // Paths never continue past the destination or loop back through the source.
      if (neighbor !== blocked) nextFrontier.push(neighbor);
    }

    if (expandForward) {
      forwardFrontier = nextFrontier;
      forwardDepth += 1;
    } else {
      backwardFrontier = nextFrontier;
      backwardDepth += 1;
    }

    if (edges.size >= TRACE_DISCOVERY_EDGE_BUDGET) {
      truncated = true;
      break;
    }
  }

  return { edges: [...edges.values()], truncated };
}

async function loadTracePairStats(
  tokenSymbol: string,
  pairs: readonly TracePair[],
): Promise<Map<string, TracePairStats>> {
  const stats = new Map<string, TracePairStats>();
  if (pairs.length === 0) return stats;

  // Counting is capped per pair so hot wallet pairs (millions of transfers)
  // cannot stall the request; capped pairs report a lower bound.
  const result = await queryReadWithRetry<{
    from_address: string;
    to_address: string;
    total_volume: string | number | null;
    transaction_count: string | number;
  }>(
    `SELECT p.from_address,
            p.to_address,
            s.total_volume,
            s.transaction_count
       FROM unnest($2::text[], $3::text[]) AS p(from_address, to_address)
      CROSS JOIN LATERAL (
        SELECT COALESCE(SUM(c.amount_normalized), 0) AS total_volume,
               COUNT(*) AS transaction_count
          FROM (
            SELECT e.amount_normalized
              FROM public.edges e
             WHERE e.token_symbol = $1
               AND e.from_address = p.from_address
               AND e.to_address = p.to_address
             LIMIT $4
          ) c
      ) s`,
    [
      tokenSymbol,
      pairs.map((pair) => pair.fromAddress),
      pairs.map((pair) => pair.toAddress),
      TRACE_HOP_STATS_ROW_CAP + 1,
    ],
    "find_address_paths_pair_stats",
  );

  for (const row of result.rows) {
    const transactionCount = Number(row.transaction_count) || 0;
    const transactionCountCapped = transactionCount > TRACE_HOP_STATS_ROW_CAP;
    stats.set(tracePairKey(String(row.from_address), String(row.to_address)), {
      totalVolume: Number(row.total_volume) || 0,
      transactionCount: transactionCountCapped
        ? TRACE_HOP_STATS_ROW_CAP
        : transactionCount,
      transactionCountCapped,
    });
  }
  return stats;
}

function mapTraceHopTransactionRow(row: QueryResultRow): TracePathHopTransaction {
  const timestamp =
    row.timestamp instanceof Date
      ? row.timestamp.toISOString()
      : row.timestamp
        ? String(row.timestamp)
        : null;
  return {
    txHash: String(row.tx_hash),
    eventIndex: Number(row.event_index),
    amount: Number(row.amount_normalized) || 0,
    timestamp,
    blockHeight: Number(row.block_height),
  };
}

async function loadRecentTracePairTransfers(
  tokenSymbol: string,
  pairs: readonly TracePair[],
  pairStats: ReadonlyMap<string, TracePairStats>,
): Promise<Map<string, TracePathHopTransaction[]>> {
  const transfers = new Map<string, TracePathHopTransaction[]>();
  const append = (row: QueryResultRow, key: string) => {
    const list = transfers.get(key) ?? [];
    list.push(mapTraceHopTransactionRow(row));
    transfers.set(key, list);
  };

  const smallPairs: TracePair[] = [];
  const largePairs: TracePair[] = [];
  for (const pair of pairs) {
    const count =
      pairStats.get(tracePairKey(pair.fromAddress, pair.toAddress))
        ?.transactionCount ?? 0;
    (count > TRACE_HOP_BATCH_SORT_MAX_ROWS ? largePairs : smallPairs).push(
      pair,
    );
  }

  if (smallPairs.length > 0) {
    // "+ 0" stops the planner from walking idx_tx_block backwards for every
    // pair; these pairs are small enough to fetch via the pair index and sort.
    const result = await queryReadWithRetry(
      `SELECT p.from_address,
              p.to_address,
              r.tx_hash,
              r.event_index,
              r.amount_normalized,
              r.timestamp,
              r.block_height
         FROM unnest($2::text[], $3::text[]) AS p(from_address, to_address)
        CROSS JOIN LATERAL (
          SELECT t.tx_hash, t.event_index, t.amount_normalized, t.timestamp, t.block_height
            FROM public.transactions t
           WHERE t.token_symbol = $1
             AND t.from_address = p.from_address
             AND t.to_address = p.to_address
             AND t.event_kind = 'transfer'
           ORDER BY (t.block_height + 0) DESC, (t.event_index + 0) DESC
           LIMIT $4
        ) r`,
      [
        tokenSymbol,
        smallPairs.map((pair) => pair.fromAddress),
        smallPairs.map((pair) => pair.toAddress),
        TRACE_HOP_RECENT_TRANSFERS,
      ],
      "find_address_paths_recent_transfers",
    );
    for (const row of result.rows) {
      append(row, tracePairKey(String(row.from_address), String(row.to_address)));
    }
  }

  // Busy pairs get their own statement so the planner can use their real
  // statistics (a backwards block scan finds recent rows almost immediately).
  await Promise.all(
    largePairs.map(async (pair) => {
      const result = await queryReadWithRetry(
        `SELECT t.tx_hash, t.event_index, t.amount_normalized, t.timestamp, t.block_height
           FROM public.transactions t
          WHERE t.token_symbol = $1
            AND t.from_address = $2
            AND t.to_address = $3
            AND t.event_kind = 'transfer'
          ORDER BY t.block_height DESC, t.event_index DESC
          LIMIT $4`,
        [
          tokenSymbol,
          pair.fromAddress,
          pair.toAddress,
          TRACE_HOP_RECENT_TRANSFERS,
        ],
        "find_address_paths_recent_transfers_busy_pair",
      );
      const key = tracePairKey(pair.fromAddress, pair.toAddress);
      for (const row of result.rows) append(row, key);
    }),
  );

  return transfers;
}

/**
 * Finds directed transfer paths from `fromAddress` to `toAddress`: every hop
 * follows a real transfer in its sending direction and every path ends at the
 * destination. Results are ordered by hop count, then by the smallest hop
 * volume (bottleneck), and each hop carries its transfer stats plus the most
 * recent transfers for that sender/receiver pair.
 */
export async function findAddressPaths(options: {
  tokenSymbol: string;
  fromAddress: string;
  toAddress: string;
  maxHops: number;
  pathLimit: number;
}): Promise<TracePathSearchResult> {
  const maxHops = Math.max(1, Math.min(Math.floor(options.maxHops), 8));
  const pathLimit = Math.max(1, Math.min(Math.floor(options.pathLimit), 100));
  const tokenSymbol = String(options.tokenSymbol || "").trim();
  const fromAddress = String(options.fromAddress || "").trim();
  const toAddress = String(options.toAddress || "").trim();

  if (!tokenSymbol || !fromAddress || !toAddress || fromAddress === toAddress) {
    return { items: [], totalPaths: 0, truncated: false };
  }

  const discovery = await discoverDirectedTraceEdges({
    tokenSymbol,
    fromAddress,
    toAddress,
    maxHops,
  });
  const enumeration = enumerateDirectedPaths({
    fromAddress,
    toAddress,
    maxHops,
    maxPaths: Math.max(pathLimit * 5, TRACE_MIN_CANDIDATE_PATHS),
    maxSteps: TRACE_SEARCH_STEP_BUDGET,
    maxDurationMs: apiConfig.traceMaxDurationMs,
    edges: discovery.edges,
  });
  const truncated = discovery.truncated || enumeration.truncated;

  if (enumeration.paths.length === 0) {
    return { items: [], totalPaths: 0, truncated };
  }

  const candidates = selectRankingCandidates(enumeration.paths, pathLimit);
  const pairStats = await loadTracePairStats(
    tokenSymbol,
    uniqueTracePairs(candidates),
  );
  const ranked = rankTracePaths(candidates, pairStats).slice(0, pathLimit);
  const recentTransfers = await loadRecentTracePairTransfers(
    tokenSymbol,
    uniqueTracePairs(ranked.map((path) => path.nodePath)),
    pairStats,
  );

  const items: TracePathItem[] = ranked.map((path) => ({
    ...path,
    hops: listPathHops(path.nodePath).map((hop) => {
      const key = tracePairKey(hop.fromAddress, hop.toAddress);
      const stats = pairStats.get(key);
      return {
        fromAddress: hop.fromAddress,
        toAddress: hop.toAddress,
        totalVolume: stats?.totalVolume ?? 0,
        transactionCount: stats?.transactionCount ?? 0,
        transactionCountCapped: stats?.transactionCountCapped ?? false,
        transactions: recentTransfers.get(key) ?? [],
      };
    }),
  }));

  return { items, totalPaths: enumeration.paths.length, truncated };
}
