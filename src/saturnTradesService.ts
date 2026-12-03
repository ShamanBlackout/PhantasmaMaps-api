import { databasePool } from "./db/connection";

export type SaturnTradeKind = "swap" | "limit" | "arb";
export type SaturnTradeSource = "saturnx" | "onchain";

export interface SaturnTradeRecord {
  id: string;
  txHash: string;
  timestamp: string;
  trader: string;
  tokenIn: string;
  amountIn: number;
  tokenOut: string;
  amountOut: number;
  valueUsd: number | null;
  kind: SaturnTradeKind;
  source: SaturnTradeSource;
}

export interface SaturnTradesResult {
  source: SaturnTradeSource | null;
  fetchedAt: string;
  items: SaturnTradeRecord[];
}

export const DEFAULT_SATURN_POOL_ADDRESSES = [
  "S3dCxj4CLFc5WsFwDMuzP85dygnRzsWo7NVaecHurU2VmMA",
  "S3d8omDir3j7kUBFU7e2j1d3jhE7hZcmPZ6A2wsmomhwz6r",
];

export function parseSaturnPoolAddresses(rawValue?: string): string[] {
  const parsed = String(rawValue ?? "")
    .split(",")
    .map((addr) => addr.trim())
    .filter((addr) => /^S3d[a-zA-Z0-9]{20,}$/.test(addr));
  return parsed.length > 0 ? parsed : [...DEFAULT_SATURN_POOL_ADDRESSES];
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function toPositiveFiniteNumber(value: unknown): number | null {
  if (value === null || value === undefined || value === "") return null;
  const numeric = Number(value);
  return Number.isFinite(numeric) && numeric > 0 ? numeric : null;
}

function normalizeIsoTimestamp(value: unknown): string | null {
  if (typeof value === "number" && Number.isFinite(value)) {
    const ms = value > 1e12 ? value : value * 1000;
    const date = new Date(ms);
    return Number.isNaN(date.getTime()) ? null : date.toISOString();
  }
  if (value instanceof Date) {
    return Number.isNaN(value.getTime()) ? null : value.toISOString();
  }
  if (typeof value === "string" && value.trim()) {
    const date = new Date(value.trim());
    return Number.isNaN(date.getTime()) ? null : date.toISOString();
  }
  return null;
}

function normalizeTradeKind(rawKind: unknown): SaturnTradeKind {
  const normalized = String(rawKind ?? "")
    .trim()
    .toLowerCase();
  if (normalized.includes("limit")) return "limit";
  if (normalized.includes("arb") || normalized === "si") return "arb";
  return "swap";
}

function normalizeSymbol(value: unknown): string {
  return String(value ?? "")
    .trim()
    .toUpperCase();
}

export function parseSaturnxTrades(payload: unknown): SaturnTradeRecord[] {
  const root = asRecord(payload);
  const dataRecord = asRecord(root?.data);
  const collection = Array.isArray(payload)
    ? payload
    : Array.isArray(root?.data)
      ? root.data
      : Array.isArray(dataRecord?.trades)
        ? dataRecord.trades
        : Array.isArray(root?.trades)
          ? root.trades
          : Array.isArray(root?.items)
            ? root.items
            : [];

  const trades: SaturnTradeRecord[] = [];
  for (const item of collection) {
    const rec = asRecord(item);
    if (!rec) continue;

    const txHash = String(
      rec.txHash ?? rec.tx_hash ?? rec.hash ?? rec.transactionHash ?? "",
    ).trim();
    const trader = String(
      rec.trader ??
        rec.address ??
        rec.account ??
        rec.wallet ??
        rec.sender ??
        "",
    ).trim();
    const tokenIn = normalizeSymbol(
      rec.tokenIn ?? rec.token_in ?? rec.tokenInSymbol ?? rec.fromToken ?? rec.symbolIn,
    );
    const tokenOut = normalizeSymbol(
      rec.tokenOut ?? rec.token_out ?? rec.tokenOutSymbol ?? rec.toToken ?? rec.symbolOut,
    );
    const amountIn = toPositiveFiniteNumber(
      rec.amountIn ?? rec.amount_in ?? rec.fromAmount,
    );
    const amountOut = toPositiveFiniteNumber(
      rec.amountOut ?? rec.amount_out ?? rec.toAmount,
    );
    const timestamp = normalizeIsoTimestamp(
      rec.timestamp ?? rec.time ?? rec.executedAt ?? rec.createdAt,
    );

    if (
      !txHash ||
      !tokenIn ||
      !tokenOut ||
      tokenIn === tokenOut ||
      amountIn === null ||
      amountOut === null ||
      !timestamp
    ) {
      continue;
    }

    const valueUsd = toPositiveFiniteNumber(
      rec.valueUsd ?? rec.value_usd ?? rec.usdValue ?? rec.amountUsd,
    );

    trades.push({
      id: String(rec.id ?? txHash),
      txHash,
      timestamp,
      trader,
      tokenIn,
      amountIn,
      tokenOut,
      amountOut,
      valueUsd,
      kind: normalizeTradeKind(rec.kind ?? rec.type),
      source: "saturnx",
    });
  }

  return trades;
}

export interface OnChainSwapLegRow {
  tx_hash: string;
  trader: string;
  ts: string | Date;
  legs: Array<{
    idx: number;
    dir: "in" | "out";
    sym: string;
    amt: number | string;
  }>;
}

/**
 * Reconstructs clean token-in / token-out trade pairs from multi-leg on-chain
 * transfers between a P2K user wallet and Saturn DEX vault contracts.
 */
export function reconstructOnChainSaturnTrades(
  rows: OnChainSwapLegRow[],
): SaturnTradeRecord[] {
  const trades: SaturnTradeRecord[] = [];

  for (const row of rows) {
    const txHash = String(row.tx_hash ?? "").trim();
    const trader = String(row.trader ?? "").trim();
    const timestamp = normalizeIsoTimestamp(row.ts);
    const legs = Array.isArray(row.legs) ? row.legs : [];

    if (!txHash || !timestamp || legs.length < 2) {
      continue;
    }

    const netByToken = new Map<string, number>();
    for (const leg of legs) {
      const sym = normalizeSymbol(leg.sym);
      const amt = toPositiveFiniteNumber(leg.amt);
      if (!sym || amt === null) continue;
      const delta = leg.dir === "out" ? amt : -amt;
      netByToken.set(sym, (netByToken.get(sym) ?? 0) + delta);
    }

    let tokenIn = "";
    let amountIn = 0;
    let tokenOut = "";
    let amountOut = 0;

    for (const [sym, net] of netByToken.entries()) {
      if (net < -1e-9 && Math.abs(net) > amountIn) {
        tokenIn = sym;
        amountIn = Math.abs(net);
      }
      if (net > 1e-9 && net > amountOut) {
        tokenOut = sym;
        amountOut = net;
      }
    }

    let kind: SaturnTradeKind = "swap";
    if (!tokenIn || !tokenOut || tokenIn === tokenOut) {
      // Multi-pool arbitrage cycles often enter and exit in the same token;
      // fall back to first inbound vs distinct outbound leg.
      const firstIn = legs.find(
        (leg) =>
          leg.dir === "in" &&
          normalizeSymbol(leg.sym) !== "" &&
          toPositiveFiniteNumber(leg.amt) !== null,
      );
      const firstInSym = firstIn ? normalizeSymbol(firstIn.sym) : "";
      const firstOut = legs.find(
        (leg) =>
          leg.dir === "out" &&
          normalizeSymbol(leg.sym) !== "" &&
          normalizeSymbol(leg.sym) !== firstInSym &&
          toPositiveFiniteNumber(leg.amt) !== null,
      );
      if (!firstIn || !firstOut) {
        continue;
      }
      tokenIn = firstInSym;
      amountIn = Number(firstIn.amt);
      tokenOut = normalizeSymbol(firstOut.sym);
      amountOut = Number(firstOut.amt);
      kind = "arb";
    }

    if (
      !tokenIn ||
      !tokenOut ||
      tokenIn === tokenOut ||
      !Number.isFinite(amountIn) ||
      !Number.isFinite(amountOut) ||
      amountIn <= 0 ||
      amountOut <= 0
    ) {
      continue;
    }

    trades.push({
      id: `${txHash}:${trader}`,
      txHash,
      timestamp,
      trader,
      tokenIn,
      amountIn,
      tokenOut,
      amountOut,
      valueUsd: null,
      kind,
      source: "onchain",
    });
  }

  return trades;
}

export async function getRecentSaturnOnChainTrades(options: {
  tokenSymbol?: string;
  limit: number;
  poolAddresses?: string[];
}): Promise<SaturnTradeRecord[]> {
  const pools =
    options.poolAddresses && options.poolAddresses.length > 0
      ? options.poolAddresses
      : DEFAULT_SATURN_POOL_ADDRESSES;
  const safeLimit = Math.max(1, Math.min(50, Math.floor(options.limit || 20)));
  const fetchRowsLimit = Math.min(200, Math.max(safeLimit * 4, 40));
  const normalizedToken = options.tokenSymbol
    ? normalizeSymbol(options.tokenSymbol)
    : "";

  const result = await databasePool.query<OnChainSwapLegRow>(
    `WITH legs AS (
       SELECT
         tx_hash,
         event_index,
         timestamp,
         token_symbol,
         amount_normalized,
         CASE WHEN to_address = ANY($1::text[]) THEN from_address ELSE to_address END AS trader,
         CASE WHEN to_address = ANY($1::text[]) THEN 'in' ELSE 'out' END AS dir
       FROM transactions
       WHERE event_kind = 'transfer'
         AND timestamp >= NOW() - INTERVAL '30 days'
         AND (
           (to_address = ANY($1::text[]) AND from_address LIKE 'P2K%')
           OR (from_address = ANY($1::text[]) AND to_address LIKE 'P2K%')
         )
     )
     SELECT
       tx_hash,
       trader,
       MAX(timestamp) AS ts,
       ARRAY_AGG(
         json_build_object(
           'idx', event_index,
           'dir', dir,
           'sym', token_symbol,
           'amt', amount_normalized
         )
         ORDER BY event_index
       ) AS legs
     FROM legs
     GROUP BY tx_hash, trader
     HAVING COUNT(1) FILTER (WHERE dir = 'in') >= 1
        AND COUNT(1) FILTER (WHERE dir = 'out') >= 1
     ORDER BY ts DESC
     LIMIT $2`,
    [pools, fetchRowsLimit],
  );

  const reconstructed = reconstructOnChainSaturnTrades(result.rows);
  const filtered = normalizedToken
    ? reconstructed.filter(
        (trade) =>
          trade.tokenIn === normalizedToken || trade.tokenOut === normalizedToken,
      )
    : reconstructed;

  return filtered.slice(0, safeLimit);
}

const SATURN_LISTED_SYMBOL_PATTERN = /^[A-Z0-9._-]{1,24}$/;

/**
 * Derives confirmed Saturn DEX token symbols directly from indexed pool balances
 * and recent on-chain P2K transfers through known Saturn pool vaults.
 */
export async function getSaturnOnChainListedTokens(options: {
  poolAddresses?: string[];
  queryImpl?: <TRow extends Record<string, unknown>>(
    sql: string,
    params?: unknown[],
  ) => Promise<{ rows: TRow[] }>;
} = {}): Promise<string[]> {
  const pools =
    options.poolAddresses && options.poolAddresses.length > 0
      ? options.poolAddresses
      : DEFAULT_SATURN_POOL_ADDRESSES;
  const query =
    options.queryImpl ??
    (<TRow extends Record<string, unknown>>(sql: string, params?: unknown[]) =>
      databasePool.query<TRow>(sql, params));

  const result = await query<{ token_symbol: string }>(
    `SELECT DISTINCT token_symbol
     FROM (
       SELECT token_symbol
       FROM public.nodes
       WHERE address = ANY($1::text[])
         AND COALESCE(balance_normalized, 0::numeric) > 0::numeric
       UNION
       SELECT token_symbol
       FROM public.transactions
       WHERE event_kind = 'transfer'
         AND timestamp >= NOW() - INTERVAL '90 days'
         AND (
           (to_address = ANY($1::text[]) AND from_address LIKE 'P2K%')
           OR (from_address = ANY($1::text[]) AND to_address LIKE 'P2K%')
         )
     ) saturn_tokens
     ORDER BY token_symbol ASC`,
    [pools],
  );

  const seen = new Set<string>();
  const symbols: string[] = [];
  for (const row of result.rows) {
    const symbol = normalizeSymbol(row.token_symbol);
    if (
      !symbol ||
      !SATURN_LISTED_SYMBOL_PATTERN.test(symbol) ||
      seen.has(symbol)
    ) {
      continue;
    }
    seen.add(symbol);
    symbols.push(symbol);
  }
  return symbols;
}

type FetchLike = (
  input: string,
  init?: { signal?: AbortSignal; headers?: Record<string, string> },
) => Promise<{ ok: boolean; status: number; json: () => Promise<unknown> }>;

export type SaturnTradesServiceOptions = {
  fetchImpl?: FetchLike;
  saturnxBaseUrl?: string;
  saturnxNetwork?: string;
  freshTtlMs?: number;
  requestTimeoutMs?: number;
  onChainFallbackImpl?: (options: {
    tokenSymbol?: string;
    limit: number;
  }) => Promise<SaturnTradeRecord[]>;
  now?: () => number;
};

export function createSaturnTradesService(
  options: SaturnTradesServiceOptions = {},
) {
  const fetchImpl: FetchLike =
    options.fetchImpl ?? (globalThis.fetch as unknown as FetchLike);
  const saturnxBaseUrl = (
    options.saturnxBaseUrl ?? "https://apiops.saturnx.cc/v1/tokens"
  ).replace(/\/$/, "");
  const saturnxNetwork = options.saturnxNetwork ?? "mainnet";
  const freshTtlMs = options.freshTtlMs ?? 30_000;
  const requestTimeoutMs = options.requestTimeoutMs ?? 3_500;
  const onChainFallbackImpl =
    options.onChainFallbackImpl ??
    ((opts) => getRecentSaturnOnChainTrades(opts));
  const now = options.now ?? Date.now;

  const cache = new Map<
    string,
    { result: SaturnTradesResult; expiresAt: number }
  >();
  const inFlight = new Map<string, Promise<SaturnTradesResult>>();

  async function fetchFromSaturnx(
    tokenSymbol: string | undefined,
    limit: number,
  ): Promise<SaturnTradeRecord[]> {
    const targetSymbol = tokenSymbol || "SOUL";
    const url = `${saturnxBaseUrl}/${encodeURIComponent(targetSymbol)}/trades?network=${encodeURIComponent(saturnxNetwork)}&kinds=people&limit=${limit}`;
    const response = await fetchImpl(url, {
      signal: AbortSignal.timeout(requestTimeoutMs),
      headers: { accept: "application/json" },
    });
    if (!response.ok) {
      throw new Error(`SaturnX trades returned ${response.status}`);
    }
    const payload = await response.json();
    return parseSaturnxTrades(payload).slice(0, limit);
  }

  async function loadTrades(
    tokenSymbol: string | undefined,
    limit: number,
  ): Promise<SaturnTradesResult> {
    const fetchedAtMs = now();
    const fetchedAt = new Date(fetchedAtMs).toISOString();
    let items: SaturnTradeRecord[] = [];
    let source: SaturnTradeSource | null = null;

    if (tokenSymbol) {
      try {
        items = await fetchFromSaturnx(tokenSymbol, limit);
        if (items.length > 0) {
          source = "saturnx";
        }
      } catch {
        items = [];
      }
    }

    if (items.length === 0) {
      try {
        items = await onChainFallbackImpl({ tokenSymbol, limit });
        if (items.length > 0) {
          source = "onchain";
        }
      } catch {
        items = [];
      }
    }

    if (items.length === 0 && !tokenSymbol) {
      try {
        items = await fetchFromSaturnx(undefined, limit);
        if (items.length > 0) {
          source = "saturnx";
        }
      } catch {
        items = [];
      }
    }

    const result: SaturnTradesResult = { source, fetchedAt, items };
    const cacheKey = `${tokenSymbol || "__all__"}:${limit}`;
    cache.set(cacheKey, {
      result,
      expiresAt: fetchedAtMs + (items.length > 0 ? freshTtlMs : 10_000),
    });
    return result;
  }

  async function getRecentTrades(optionsArg: {
    tokenSymbol?: string;
    limit?: number;
  } = {}): Promise<SaturnTradesResult> {
    const tokenSymbol = optionsArg.tokenSymbol
      ? normalizeSymbol(optionsArg.tokenSymbol)
      : undefined;
    const limit = Math.max(1, Math.min(50, Math.floor(optionsArg.limit ?? 20)));
    const cacheKey = `${tokenSymbol || "__all__"}:${limit}`;

    const cached = cache.get(cacheKey);
    if (cached && cached.expiresAt > now()) {
      return cached.result;
    }

    const pending = inFlight.get(cacheKey);
    if (pending) return pending;

    const request = loadTrades(tokenSymbol, limit).finally(() =>
      inFlight.delete(cacheKey),
    );
    inFlight.set(cacheKey, request);
    return request;
  }

  return {
    getRecentTrades,
    clear: () => {
      cache.clear();
      inFlight.clear();
    },
  };
}
