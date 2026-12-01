try {
  process.loadEnvFile();
} catch (error) {
  // .env is optional; containers and hosted platforms inject env vars directly.
  if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
    throw error;
  }
}

function readNumber(name: string, fallback: number): number {
  const rawValue = process.env[name];

  if (!rawValue) {
    return fallback;
  }

  const parsed = Number(rawValue);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function readPositiveNumber(name: string, fallback: number): number {
  const rawValue = process.env[name];

  if (!rawValue) {
    return fallback;
  }

  const parsed = Number(rawValue);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function readBoolean(name: string, fallback: boolean): boolean {
  const rawValue = process.env[name];

  if (!rawValue) {
    return fallback;
  }

  return rawValue.toLowerCase() === "true";
}

function readList(name: string, fallback: string[]): string[] {
  const rawValue = process.env[name];

  if (!rawValue) {
    return fallback;
  }

  return rawValue
    .split(",")
    .map((item) => item.trim())
    .filter(Boolean);
}

export const attemptsPerRpc = readNumber("PHANTASMA_RPC_ATTEMPTS", 2);
export const requestTimeoutMs = readNumber("PHANTASMA_RPC_TIMEOUT_MS", 6000);

export const rpcConfig = {
  urls: readList("PHANTASMA_RPC_URLS", [
    "https://pharpc1.phantasma.info/rpc",
    "https://pharpc2.phantasma.info/rpc",
  ]),
  nexus: process.env.PHANTASMA_NEXUS ?? "mainnet",
  chain: process.env.PHANTASMA_CHAIN ?? "main",
  attemptsPerRpc,
  requestTimeoutMs,
  blockRequestIntervalMs: readNumber(
    "PHANTASMA_BLOCK_REQUEST_INTERVAL_MS",
    1000,
  ),
  blockMaxConcurrent: readNumber("PHANTASMA_RPC_BLOCK_MAX_CONCURRENT", 4),
  metadataRequestIntervalMs: readNumber(
    "PHANTASMA_METADATA_REQUEST_INTERVAL_MS",
    500,
  ),
  metadataMaxConcurrent: readNumber("PHANTASMA_RPC_METADATA_MAX_CONCURRENT", 8),
} as const;

export const syncConfig = {
  initialBackfillStartBlock: 6525260,
  blockLogInterval: readNumber("PHANTASMA_SYNC_BLOCK_LOG_INTERVAL", 100),
  workerCount: readNumber("PHANTASMA_SYNC_WORKER_COUNT", 4),
  peakWorkerCount: readNumber("PHANTASMA_SYNC_PEAK_WORKER_COUNT", 2),
  peakHoursStartUtc: readNumber("PHANTASMA_SYNC_PEAK_HOURS_START_UTC", 12),
  peakHoursEndUtc: readNumber("PHANTASMA_SYNC_PEAK_HOURS_END_UTC", 22),
  interBlockDelayMs: readNumber("PHANTASMA_SYNC_INTER_BLOCK_DELAY_MS", 0),
  claimMaxAttempts: readNumber("PHANTASMA_SYNC_CLAIM_MAX_ATTEMPTS", 3),
  claimRetryBaseDelaySeconds: readNumber(
    "PHANTASMA_SYNC_CLAIM_RETRY_BASE_DELAY_SECONDS",
    30,
  ),
  claimRetryMaxDelaySeconds: readNumber(
    "PHANTASMA_SYNC_CLAIM_RETRY_MAX_DELAY_SECONDS",
    900,
  ),
  claimStaleAfterSeconds: readNumber(
    "PHANTASMA_SYNC_CLAIM_STALE_AFTER_SECONDS",
    1800,
  ),
  captureRawEvents: readBoolean("PHANTASMA_CAPTURE_RAW_EVENTS", true),
} as const;

export const apiConfig = {
  port: readNumber("PHANTASMA_API_PORT", 3000),
  graphDefaultDepth: 1,
  graphHardMaxDepth: 2,
  graphStageCoreEdgeLimit: readPositiveNumber(
    "PHANTASMA_GRAPH_STAGE_CORE_EDGE_LIMIT",
    300,
  ),
  tokenGraphStageBaseEdgeLimit: readPositiveNumber(
    "PHANTASMA_TOKEN_GRAPH_STAGE_BASE_EDGE_LIMIT",
    600,
  ),
  graphMaxEdgesPerRequest: readNumber(
    "PHANTASMA_GRAPH_MAX_EDGES_PER_REQUEST",
    1200,
  ),
  tokenGraphMaxEdges: readPositiveNumber(
    "PHANTASMA_TOKEN_GRAPH_MAX_EDGES",
    1200,
  ),
  reconcileMaxNodes: readPositiveNumber(
    "PHANTASMA_GRAPH_RECONCILE_MAX_NODES",
    50,
  ),
  reconcileConcurrency: readPositiveNumber(
    "PHANTASMA_GRAPH_RECONCILE_CONCURRENCY",
    8,
  ),
  reconcileCacheTtlMs: readPositiveNumber(
    "PHANTASMA_GRAPH_RECONCILE_CACHE_TTL_MS",
    30_000,
  ),
  traceMaxDurationMs: readPositiveNumber(
    "PHANTASMA_TRACE_MAX_DURATION_MS",
    250,
  ),
  rateLimitEnabled: readBoolean("PHANTASMA_API_RATE_LIMIT_ENABLED", true),
  rateLimitWindowMs: readPositiveNumber(
    "PHANTASMA_API_RATE_LIMIT_WINDOW_MS",
    60_000,
  ),
  rateLimitStandardMax: readPositiveNumber(
    "PHANTASMA_API_RATE_LIMIT_STANDARD_MAX",
    180,
  ),
  rateLimitHeavyMax: readPositiveNumber(
    "PHANTASMA_API_RATE_LIMIT_HEAVY_MAX",
    30,
  ),
  cacheServeStale: readBoolean("PHANTASMA_API_CACHE_SERVE_STALE", true),
  cacheStaleMaxMs: readPositiveNumber(
    "PHANTASMA_API_CACHE_STALE_MAX_MS",
    300000,
  ),
  responseCacheMaxEntries: readPositiveNumber(
    "PHANTASMA_API_RESPONSE_CACHE_MAX_ENTRIES",
    1000,
  ),
  precomputeTtlMs: readPositiveNumber(
    "PHANTASMA_API_PRECOMPUTE_TTL_MS",
    180000,
  ),
  transactionPageSizeDefault: readNumber("PHANTASMA_TX_PAGE_SIZE", 50),
  transactionPageSizeMax: readNumber("PHANTASMA_TX_PAGE_SIZE_MAX", 250),
  // Deep OFFSET scans are expensive; reject pages that start beyond this row.
  paginationMaxOffset: readPositiveNumber(
    "PHANTASMA_API_PAGINATION_MAX_OFFSET",
    1_000_000,
  ),
  priceSaturnxBaseUrl:
    process.env.PRICE_SATURNX_API_URL || "https://apiops.saturnx.cc/v1/tokens",
  priceSaturnxNetwork: process.env.PRICE_SATURNX_NETWORK || "mainnet",
  priceExplorerTokensUrl:
    process.env.PRICE_EXPLORER_TOKENS_API_URL ||
    "https://api-explorer.phantasma.info/api/v1/tokens",
  priceCoingeckoIds: process.env.PRICE_COINGECKO_IDS,
  priceCacheTtlMs: readPositiveNumber("PRICE_CACHE_TTL_MS", 60000),
  priceStaleMaxMs: readPositiveNumber("PRICE_STALE_MAX_MS", 3600000),
} as const;

export const databaseConfig = {
  connectionString: process.env.DATABASE_URL,
  host: process.env.PGHOST,
  port: process.env.PGPORT ? readNumber("PGPORT", 5432) : undefined,
  user: process.env.PGUSER,
  password: process.env.PGPASSWORD,
  database: process.env.PGDATABASE,
  ssl: readBoolean("PGSSL", false),
  sslCaCert: process.env.DATABASE_CA_CERT || undefined,
  sslRootCertPath: process.env.PGSSLROOTCERT || undefined,
} as const;

export const connectionPoolConfig = {
  connectionString: process.env.CONNECTION_POOL || process.env.DATABASE_URL,
  host: process.env.PGHOST,
  port: process.env.PGPORT ? readNumber("PGPORT", 5432) : undefined,
  user: process.env.PGUSER,
  password: process.env.PGPASSWORD,
  database: process.env.PGDATABASE,
  ssl: readBoolean("PGSSL", false),
  sslCaCert: process.env.DATABASE_CA_CERT || undefined,
  sslRootCertPath: process.env.PGSSLROOTCERT || undefined,
} as const;

export const cacheDatabaseConfig = {
  connectionString: process.env.CACHE_DATABASE_URL,
  host: process.env.CACHE_PGHOST,
  port: process.env.CACHE_PGPORT ? readNumber("CACHE_PGPORT", 5432) : undefined,
  user: process.env.CACHE_PGUSER,
  password: process.env.CACHE_PGPASSWORD,
  database: process.env.CACHE_PGDATABASE,
  ssl: readBoolean("CACHE_PGSSL", readBoolean("PGSSL", false)),
  sslCaCert:
    process.env.CACHE_DATABASE_CA_CERT ||
    process.env.DATABASE_CA_CERT ||
    undefined,
  sslRootCertPath:
    process.env.CACHE_PGSSLROOTCERT || process.env.PGSSLROOTCERT || undefined,
} as const;
