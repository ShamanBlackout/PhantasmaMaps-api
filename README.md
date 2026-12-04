# PHANTASMAMAPS-API(7)

## NAME

PhantasmaMaps-api - Phantasma blockchain ingestion workers, PostgreSQL graph store, and HTTP API for token graph, holder, and transaction queries.

## SYNOPSIS

```text
npm run api
npm run sync
npm run backfill
npm run backfill:dry-run
npm run label:dry-run
npm run label:review-sample
npm run sync:nodes-normalized
npm run verify:indexes
npm run maintenance:zero-stale
npm run check
npm test
npm run test:rpc
npm run test:db-snapshot
npm run cleanup:claims
```

## TABLE OF CONTENTS

- [NAME](#name)
- [SYNOPSIS](#synopsis)
- [TABLE OF CONTENTS](#table-of-contents)
- [DESCRIPTION](#description)
- [PROJECT STRUCTURE](#project-structure)
- [ARCHITECTURE](#architecture)
- [REQUIREMENTS](#requirements)
- [INSTALLATION](#installation)
- [ENVIRONMENT](#environment)
- [COMMANDS](#commands)
- [DEPLOYMENT](#deployment)
- [CLEANUP TIMER](#cleanup-timer)
- [HTTP API](#http-api)
- [DATABASE LAYOUT](#database-layout)
- [MIGRATIONS AND ROLLBACK](#migrations-and-rollback)
- [OPERATIONAL MODEL](#operational-model)
- [DEVELOPER MANUAL](#developer-manual)
- [OPERATOR RUNBOOK](#operator-runbook)
- [DEVELOPMENT NOTES](#development-notes)
- [SEE ALSO](#see-also)

## DESCRIPTION

PhantasmaMaps-api ingests transfer, mint, burn, and KCAL gas-fee activity from the Phantasma chain, normalizes token metadata and balances, stores derived graph/analytics tables in PostgreSQL, and exposes an HTTP API for graph, holder, transaction, token health, Saturn DEX flow, network overlap, and wallet intelligence queries. The codebase is split into five main concerns:

1. RPC access and throttling.
2. Transfer extraction, KCAL `gas_fee` event separation, same-transaction ping-pong dust filtering, and normalization.
3. Database upsert, sync-state, block-claim management, daily token health/issuance metrics, and embedded monthly wallet-labeling scheduling (PostgreSQL advisory lock `73421901`).
4. Server-side token pricing (`SaturnX`, `CoinGecko`, explorer fallback) and Saturn DEX trade attribution.
5. Read-only HTTP API endpoints for graph, transaction, analytics, and wallet intelligence consumers.

The worker side processes blocks by height. Each block is claimed through the `block_sync_claims` table, fetched from RPC, parsed into transfers (`transfer`, `mint`, `burn`, `gas_fee`), enriched with balances and token metadata, then written into `transactions`, `nodes`, `edges`, `token_metadata`, `address_connections`, `token_daily_metrics`, `wallet_daily_activity`, and `sync_state`. The chain-wide checkpoint uses the synthetic token symbol `__chain__` to represent the highest contiguous completed block.

## PROJECT STRUCTURE

```text
src/
  apiServer.ts                 # Express app assembly + server lifecycle
  http/                        # shared request parsing, response envelopes, cache keys, deps
  routes/                      # route handlers grouped by area (system, tokens, tokenGraph, addressGraph, lists, analytics)
  database.ts                  # barrel re-exporting src/db/*
  db/                          # pools, ingestion, graph/list queries, analytics, API cache
  rpcClient.ts
  syncService.ts
  transferParser.ts
  tokenPriceService.ts         # server-side price aggregation with stale cache fallback
  saturnTradesService.ts       # live SaturnX trade feed + on-chain pool fallback
  monthlyLabelingScheduler.ts  # advisory-locked monthly heuristic labeling scheduler
  knownAddressRegistry.ts      # curated exchange/treasury/contract address labels
  ...other worker and utility entrypoints
sql/
  migrations/
    001_init.sql
    ...
    020_token_health_metrics.sql
  maintenance/
    004_truncate_all.sql
README.md
DEVELOPER_MANUAL.md
docker-compose.yml
Dockerfile
```

## ARCHITECTURE

```text
Phantasma RPC
    |
    v
src/rpcClient.ts
    |
    v
src/transferParser.ts ----> src/syncService.ts ----> src/database.ts ----> PostgreSQL
                                                |
                                                v
                                           src/apiServer.ts
```

### Data Flow

1. A worker determines the next block to process from `block_sync_claims`.
2. `src/rpcClient.ts` fetches the block, account balances, and token metadata.
3. `src/transferParser.ts` pairs `TOKENSEND` and `TOKENRECEIVE` events into transfers, separates `gas_fee` events from voluntary burns, and filters same-tx ping-pong dust transfers.
4. `src/syncService.ts` enriches those events with node balances and token metadata.
5. `src/database.ts` persists transfers, nodes, edges, connection summaries, daily metrics, token metadata, and sync checkpoints.
6. `advanceChainSyncHeightFromClaims()` advances `__chain__` only when the completed range is contiguous.
7. `src/apiServer.ts` serves query endpoints from the stored data.

## REQUIREMENTS

- Node.js 22 or newer.
- PostgreSQL reachable through `DATABASE_URL` or discrete `PG*` settings.
- Network access to one or more Phantasma RPC endpoints.

## INSTALLATION

1. Install dependencies.

```bash
npm install
```

2. Create `.env` from `.env.example` and fill in database credentials.

3. Apply SQL files in ascending order:

```text
sql/migrations/001_init.sql
sql/migrations/002_transactions.sql
sql/migrations/003_sync_state.sql
sql/migrations/004_token_metadata.sql
sql/migrations/005_nodes_balance_normalized.sql
sql/migrations/006_edges_amount_normalized.sql
sql/migrations/007_transactions_amount_normalized.sql
sql/migrations/008_block_sync_claims.sql
sql/migrations/009_performance_indexes.sql
sql/migrations/010_address_connections.sql
sql/migrations/011_analytics_daily.sql
sql/migrations/012_labeling_support.sql
sql/migrations/013_query_cache.sql
sql/migrations/014_transaction_event_kind.sql
sql/migrations/015_graph_query_indexes.sql
sql/migrations/016_api_precomputed_views.sql
sql/migrations/017_db_maintenance_and_index_cleanup.sql
sql/migrations/018_gas_fee_separation.sql
sql/migrations/019_pg_cron_maintenance.sql
sql/migrations/020_token_health_metrics.sql
```

Notes:
- If you use a dedicated cache database (`CACHE_DATABASE_URL`), apply `sql/migrations/013_query_cache.sql` to the cache DB connection and apply all other migrations to the main database connection.
- Migrations `015`, `017`, and `018` include `CREATE INDEX CONCURRENTLY` or `VACUUM` statements and must run with autocommit enabled (outside a multi-statement `BEGIN`/`COMMIT` transaction block).
- `019_pg_cron_maintenance.sql` configures recurring `pg_cron` jobs (requires the `pg_cron` extension).

4. Start the API or one of the worker commands.

## MIGRATIONS AND ROLLBACK

There is no built-in migration runner in this repository. Apply the SQL files manually or from external deployment tooling.

### Manual Migration Commands

PowerShell example using `psql` and `DATABASE_URL` from `.env`:

```powershell
$env:DATABASE_URL = "postgres://USER:PASSWORD@HOST:25060/DBNAME?sslmode=require"
psql $env:DATABASE_URL -f .\sql/migrations/001_init.sql
psql $env:DATABASE_URL -f .\sql/migrations/002_transactions.sql
psql $env:DATABASE_URL -f .\sql/migrations/003_sync_state.sql
psql $env:DATABASE_URL -f .\sql/migrations/004_token_metadata.sql
psql $env:DATABASE_URL -f .\sql/migrations/005_nodes_balance_normalized.sql
psql $env:DATABASE_URL -f .\sql/migrations/006_edges_amount_normalized.sql
psql $env:DATABASE_URL -f .\sql/migrations/007_transactions_amount_normalized.sql
psql $env:DATABASE_URL -f .\sql/migrations/008_block_sync_claims.sql
psql $env:DATABASE_URL -f .\sql/migrations/009_performance_indexes.sql
psql $env:DATABASE_URL -f .\sql/migrations/010_address_connections.sql
psql $env:DATABASE_URL -f .\sql/migrations/011_analytics_daily.sql
psql $env:DATABASE_URL -f .\sql/migrations/012_labeling_support.sql
psql $env:DATABASE_URL -f .\sql/migrations/013_query_cache.sql
psql $env:DATABASE_URL -f .\sql/migrations/014_transaction_event_kind.sql
psql $env:DATABASE_URL -f .\sql/migrations/015_graph_query_indexes.sql
psql $env:DATABASE_URL -f .\sql/migrations/016_api_precomputed_views.sql
psql $env:DATABASE_URL -f .\sql/migrations/017_db_maintenance_and_index_cleanup.sql
psql $env:DATABASE_URL -f .\sql/migrations/018_gas_fee_separation.sql
psql $env:DATABASE_URL -f .\sql/migrations/019_pg_cron_maintenance.sql
psql $env:DATABASE_URL -f .\sql/migrations/020_token_health_metrics.sql
```

Bash example:

```bash
export DATABASE_URL="postgres://USER:PASSWORD@HOST:25060/DBNAME?sslmode=require"
for file in \
  sql/migrations/001_init.sql \
  sql/migrations/002_transactions.sql \
  sql/migrations/003_sync_state.sql \
  sql/migrations/004_token_metadata.sql \
  sql/migrations/005_nodes_balance_normalized.sql \
  sql/migrations/006_edges_amount_normalized.sql \
  sql/migrations/007_transactions_amount_normalized.sql \
  sql/migrations/008_block_sync_claims.sql \
  sql/migrations/009_performance_indexes.sql \
  sql/migrations/010_address_connections.sql \
  sql/migrations/011_analytics_daily.sql \
  sql/migrations/012_labeling_support.sql \
  sql/migrations/013_query_cache.sql \
  sql/migrations/014_transaction_event_kind.sql \
  sql/migrations/015_graph_query_indexes.sql \
  sql/migrations/016_api_precomputed_views.sql \
  sql/migrations/017_db_maintenance_and_index_cleanup.sql \
  sql/migrations/018_gas_fee_separation.sql \
  sql/migrations/019_pg_cron_maintenance.sql \
  sql/migrations/020_token_health_metrics.sql; do
  psql "$DATABASE_URL" -f "$file"
done
```

### Recommended Pre-Deployment Backup

Create a backup before applying schema changes:

```bash
pg_dump "$DATABASE_URL" > phantasmamaps-predeploy.sql
```

### Rollback Strategy

This repository does not ship reversible `down` migrations. In practice, rollback means one of these paths:

1. Restore the database from a backup taken before the migration.
2. If the issue is data-only and you intend to rebuild derived state, truncate runtime tables with [sql/maintenance/004_truncate_all.sql](sql/maintenance/004_truncate_all.sql), then rerun backfill.
3. If a migration only adds nullable columns or indexes and the application still runs, fix forward with a follow-up migration instead of dropping production data.

Restore from a SQL backup:

```bash
psql "$DATABASE_URL" -f phantasmamaps-predeploy.sql
```

Reset runtime tables and rebuild derived state:

```bash
psql "$DATABASE_URL" -f sql/maintenance/004_truncate_all.sql
npm run backfill
```

Important note: [sql/maintenance/004_truncate_all.sql](sql/maintenance/004_truncate_all.sql) clears `edges`, `nodes`, `transactions`, `sync_state`, and `graph_versions`. It does not remove `token_metadata` or `block_sync_claims`, so use it only when that partial reset matches the repair you need.

## ENVIRONMENT

The application loads environment variables through `process.loadEnvFile()` in Node 22, so a local `.env` file is read automatically when present. A missing `.env` is ignored, so containers and hosted platforms can provide variables directly.

### Database

`DATABASE_URL`
: Full PostgreSQL connection string. If set, it takes precedence over discrete `PG*` settings.

`CONNECTION_POOL`
: Optional PostgreSQL pooler URL for API reads only (for example, managed PgBouncer endpoints).

Connection mode by process:

- `npm run api` uses `CONNECTION_POOL` when present, otherwise falls back to `DATABASE_URL`.
- `npm run sync`, `npm run backfill`, `npm run sync:nodes-normalized`, `npm run cleanup:claims`, and other worker/maintenance jobs always use `DATABASE_URL` (or direct `PG*` settings).
- If a worker/sync command is started without direct DB settings, startup fails fast instead of silently using `CONNECTION_POOL`.

`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`
: Optional discrete PostgreSQL connection settings.

`PGSSL`
: `true` enables TLS with server-certificate and hostname verification. Without a custom CA certificate, Node.js uses its trusted system certificate authorities.

`DATABASE_CA_CERT`
: PEM-encoded CA certificate for the database server (literal `\n` sequences are accepted). When set, TLS is enabled and the server certificate and hostname are verified against this CA. On DigitalOcean App Platform you can bind this to `${your-db.CA_CERT}`.

`PGSSLROOTCERT`
: Path to a CA certificate file. Used like `DATABASE_CA_CERT` when that variable is not set.

If the database certificate is not trusted by the Node.js system certificate store,
configure `DATABASE_CA_CERT` or `PGSSLROOTCERT`. Connections fail rather than
silently accepting an unverified server certificate.

Note: node-postgres gives TLS parameters inside the connection string (`sslmode`, `sslrootcert`, ...) precedence over the settings above. To use `DATABASE_CA_CERT`/`PGSSLROOTCERT`, leave `sslmode` out of `DATABASE_URL`/`CONNECTION_POOL`.

### Dedicated Cache Database (Optional)

Use these only if you want the API response cache table (`api_query_cache`) in a different PostgreSQL database than your main graph data.

`CACHE_DATABASE_URL`
: Full PostgreSQL connection string for cache storage only. If set, cache reads/writes use this DB while all other data stays on `DATABASE_URL`.

`CACHE_PGHOST`, `CACHE_PGPORT`, `CACHE_PGUSER`, `CACHE_PGPASSWORD`, `CACHE_PGDATABASE`
: Optional discrete cache PostgreSQL settings, equivalent to `PG*` but scoped to cache only.

`CACHE_PGSSL`
: `true` enables TLS for cache DB. Defaults to `PGSSL` when omitted.

`CACHE_DATABASE_CA_CERT`, `CACHE_PGSSLROOTCERT`
: CA certificate (PEM or file path) for the cache DB. Default to `DATABASE_CA_CERT` / `PGSSLROOTCERT` when omitted.

Cache freshness for token-scoped keys is validated against main DB
`sync_state.updated_at` for that token symbol. If the cache row is older than
the token sync checkpoint, the API treats it as stale, fetches fresh data from
main DB, updates `api_query_cache`, and serves the fresh response.

### API

`PHANTASMA_API_PORT`
: HTTP port. Default: `3000`.

`PHANTASMA_API_CORS_ORIGINS`
: Comma-separated allowed origins. If omitted, CORS is permissive and a startup warning is logged when `NODE_ENV=production`; set it to the deployed frontend origin(s) in production.

`PHANTASMA_API_ACCESS_LOG`
: HTTP access logging toggle (`false` disables stdout request logging outside test processes). Default: enabled.

### Token Prices

Prices are fetched server-side so browsers never contact third-party price feeds
(which may be blocked by ISP filters or rate-limited per visitor IP). Sources are
queried in parallel and preferred in this order: SaturnX, CoinGecko (only for
symbols with a configured id), Phantasma explorer. Quotes are cached in memory;
if every source fails, the last good quote is served with `stale: true`.

`PRICE_SATURNX_API_URL`
: SaturnX tokens endpoint. Default: `https://apiops.saturnx.cc/v1/tokens`.

`PRICE_SATURNX_NETWORK`
: SaturnX network query value. Default: `mainnet`.

`PRICE_EXPLORER_TOKENS_API_URL`
: Phantasma explorer tokens endpoint. Default:
  `https://api-explorer.phantasma.info/api/v1/tokens`.

`PRICE_COINGECKO_IDS`
: Comma-separated `SYMBOL:coingecko-id` pairs. Default:
  `SOUL:phantasma,KCAL:phantasma-energy`.

`PRICE_CACHE_TTL_MS`
: Fresh quote lifetime. Default: `60000`.

`PRICE_STALE_MAX_MS`
: How long the last good quote may be served when all sources fail. Default:
  `3600000`.

### Saturn DEX & Entity Labeling

`SATURN_POOL_ADDRESSES`
: Comma-separated `S3d...` Saturn DEX contract/pool addresses used for on-chain swap fallback and DEX flow attribution. Defaults to the configured mainnet Saturn pool addresses.

`KNOWN_ADDRESS_LABELS_JSON`
: Optional JSON object mapping wallet/contract addresses to curated entity labels (e.g., exchange, treasury, pool) that take precedence in entity flow attribution and labeling.

`PHANTASMA_MONTHLY_LABELING_ENABLED`
: Enables the embedded monthly heuristic labeling scheduler (coordinated via PostgreSQL advisory lock `73421901`). Default: `true`.

`PHANTASMA_MONTHLY_LABELING_DAY_UTC`
: UTC day of month (`1..28`) to run scheduled labeling. Default: `1`.

`PHANTASMA_MONTHLY_LABELING_HOUR_UTC`
: UTC hour (`0..23`) to run scheduled labeling. Default: `5`.

`PHANTASMA_MONTHLY_LABELING_MAX_UPDATES`
: Maximum label updates per scheduled run (`1..100000`). Default: `5000`.

`PHANTASMA_MONTHLY_LABELING_MIN_CONFIDENCE`
: Minimum confidence score (`0..1`) required to apply heuristic labels. Default: `0.75`.

`PHANTASMA_MONTHLY_LABELING_CHECK_INTERVAL_MS`
: Interval between scheduler due-time checks (`1000..86400000`). Default: `600000`.

`PHANTASMA_MONTHLY_LABELING_RETRY_COOLDOWN_MS`
: Cooldown before retrying after a scheduler run error (`1000..86400000`). Default: `3600000`.

### RPC

`PHANTASMA_RPC_URLS`
: Comma-separated list of Phantasma RPC URLs.

`PHANTASMA_NEXUS`
: Nexus name. Default: `mainnet`.

`PHANTASMA_CHAIN`
: Chain name. Default: `main`.

`PHANTASMA_RPC_ATTEMPTS`
: Retry count per RPC URL. Default: `2`.

`PHANTASMA_RPC_TIMEOUT_MS`
: Per-request timeout. Default: `6000`.

`PHANTASMA_BLOCK_REQUEST_INTERVAL_MS`
: Minimum delay between block request start times. Default: `1000`.

`PHANTASMA_RPC_BLOCK_MAX_CONCURRENT`
: Maximum concurrent block RPC requests. Default: `4`.

`PHANTASMA_METADATA_REQUEST_INTERVAL_MS`
: Minimum delay between metadata request start times. Default: `500`.

`PHANTASMA_RPC_METADATA_MAX_CONCURRENT`
: Maximum concurrent metadata RPC requests. Default: `8`.

### Sync Behavior

`PHANTASMA_SYNC_WORKER_COUNT`
: Worker count for block processing. Default: `4`.

`PHANTASMA_SYNC_PEAK_WORKER_COUNT`
: Worker count used during peak hours. Default: `2`.

`PHANTASMA_SYNC_PEAK_HOURS_START_UTC`
: Inclusive UTC hour to begin peak profile. Default: `12`.

`PHANTASMA_SYNC_PEAK_HOURS_END_UTC`
: Exclusive UTC hour to end peak profile. Default: `22`.

`PHANTASMA_SYNC_INTER_BLOCK_DELAY_MS`
: Optional delay between committed blocks per worker to reduce DB pressure. Default: `0`.

`PHANTASMA_SYNC_BLOCK_LOG_INTERVAL`
: Log every N processed blocks. Default: `100`.

`PHANTASMA_SYNC_CLAIM_MAX_ATTEMPTS`
: Maximum attempts before a claim is considered exhausted. Default: `3`.

`PHANTASMA_SYNC_CLAIM_RETRY_BASE_DELAY_SECONDS`
: Retry backoff base delay. Default: `30`.

`PHANTASMA_SYNC_CLAIM_RETRY_MAX_DELAY_SECONDS`
: Retry backoff cap. Default: `900`.

`PHANTASMA_SYNC_CLAIM_STALE_AFTER_SECONDS`
: Claim age after which a `claimed` row is reset to `pending`. Default: `1800`.

`PHANTASMA_CAPTURE_RAW_EVENTS`
: Store raw event metadata for transfers. Default: `true`.

### API Limits

`PHANTASMA_GRAPH_MAX_EDGES_PER_REQUEST`
: Per-request cap for address graph traversal. Default: `1200`.

`PHANTASMA_TOKEN_GRAPH_MAX_EDGES`
: Maximum full-token graph edge count. Default: `5000`.

`PHANTASMA_TX_PAGE_SIZE`
: Default transaction page size. Default: `50`.

`PHANTASMA_TX_PAGE_SIZE_MAX`
: Maximum transaction page size. Default: `250`.

`PHANTASMA_API_PAGINATION_MAX_OFFSET`
: Largest row offset accepted by paginated endpoints (`/transactions`, `/labels/nodes`). Requests for later pages return `400 PAGINATION_INVALID`. Default: `1000000`.

`PHANTASMA_GRAPH_STAGE_CORE_EDGE_LIMIT`
: Edge cap for staged address graph core fetches. Default: `300`.

`PHANTASMA_TOKEN_GRAPH_STAGE_BASE_EDGE_LIMIT`
: Edge cap for staged token graph base fetches. Default: `600`.

`PHANTASMA_API_CACHE_SERVE_STALE`
: Serve stale persistent-cache payloads while refreshing in the background window. Default: `true`.

`PHANTASMA_API_CACHE_STALE_MAX_MS`
: Maximum age for serving stale persistent-cache rows. Default: `300000`.

`PHANTASMA_API_RESPONSE_CACHE_MAX_ENTRIES`
: Maximum number of responses kept in the in-memory response cache. Expired entries are swept every minute; when full, the oldest entry is evicted. Default: `1000`.

`PHANTASMA_API_PRECOMPUTE_TTL_MS`
: TTL for persisted precomputed API view payloads. Default: `180000`.

### Maintenance

`PHANTASMA_CLAIM_CLEANUP_DAYS`
: Days of completed block claims to retain before cleanup. Default: `2`.

## COMMANDS

`npm run api`
: Starts the Express API server from TypeScript sources (via `tsx`).

`npm start`
: Alias for `npm run api`. `tsx` is a runtime dependency, so source-based startup also works with production-only dependencies.

`npm run build`
: Bundles `src/startApiServer.ts` and `src/backfill.ts` into self-contained `dist/*.js` files with esbuild.

`npm run start:prod`
: Runs the bundled API server (`node dist/startApiServer.js`). Run `npm run build` first.

`npm run sync`
: Runs incremental sync from the current committed chain height to the latest RPC height.

`npm run backfill`
: Runs a historical backfill, then normalizes node, edge, and transaction amounts.

`npm run backfill:dry-run`
: Parses five blocks starting from the configured backfill block and writes a JSON report without touching the database.

`npm run label:dry-run`
: Scores per-token wallet activity for candidate labels (Hub, Distributor, Hub Receiver, High Inbound Activity, High Outbound Activity) across all historical data by default, and writes `labeling-dry-run.json` without modifying database labels.

The rubric (`src/labelingRubric.ts`, version `label-rubric-v2`) stores readable names in `label` (shown as the wallet name in the map) and stable codes in `label_type` (`hub`, `distributor`, `receiver`, `inbound_activity`, `outbound_activity`). To avoid statistical noise it:

- skips tokens with fewer than 10 scored wallets (`--label-min-population=N`);
- requires at least 3 transactions in the flagged direction (`--label-min-tx=N`) and at least 2 counterparties for spread-based labels (`--label-min-counterparties=N`);
- only treats a wallet as above the p95/p99 threshold when it is also above the token median, so airdrop-shaped tokens are not flagged wholesale;
- lowers confidence for tokens with fewer than 100 scored wallets.

When no `--label-token` is provided, the scorer runs token-by-token batching automatically to avoid query timeouts on large all-time datasets.

`node ./node_modules/tsx/dist/cli.mjs src/labelingDryRun.ts --label-all-time --label-token=SOUL`
: Runs the same scorer on all historical transactions, optionally scoped to one token symbol.

`node ./node_modules/tsx/dist/cli.mjs src/labelingDryRun.ts --label-days=30 --label-token=SOUL --label-limit=25 --label-persist-scores`
: Upserts scored wallet features and candidate labels into `node_label_scores` for later review, while still writing the dry-run JSON report. Use `--label-days=...` only when you intentionally want a bounded time window instead of all-time.

`node ./node_modules/tsx/dist/cli.mjs src/labelingDryRun.ts --label-disable-batch-tokens`
: Runs a single aggregate query across all tokens (not recommended for large all-time datasets).

`node ./node_modules/tsx/dist/cli.mjs src/labelingDryRun.ts --label-query-timeout-ms=600000`
: Increases the per-query timeout for heavy all-time scoring batches.

`node ./node_modules/tsx/dist/cli.mjs src/labelingDryRun.ts --label-days=30 --label-token=SOUL --label-apply --label-min-confidence=0.8 --label-max-updates=200`
: Applies candidate labels to `nodes` and writes audit rows to `node_label_history`. Re-runs only write history when the label, confidence, or evidence actually changes. Scored wallets that no longer qualify have their heuristic label cleared (also audited); add `--label-keep-stale` to skip that. Manual labels are protected by default; add `--label-overwrite-manual` only when intentionally replacing manually curated labels.

`npm run label:review-sample` (or `node ./node_modules/tsx/dist/cli.mjs src/labelingReviewSample.ts --label-source=heuristic_rubric_v1 --label-token=SOUL --label-per-label=8 --label-max-total=80`)
: Produces a stratified manual-review sample in `labeling-review-sample.json` with current label evidence, recent activity, and blank review fields to annotate.

`npm run sync:nodes-normalized`
: Refreshes token metadata and tracked node balances, then normalizes node, edge, and transaction amounts.

`npm run verify:indexes`
: Verifies expected PostgreSQL indexes are present on the target database.

`npm run maintenance:zero-stale`
: Zeroes stale balances on inactive token node rows via `src/zeroStaleTokenRows.ts`.

`npm run check`
: Runs TypeScript type-checking (`tsc --noEmit`).

`npm test`
: Runs the full Node test suite (`src/**/*.test.ts`). Execute `npm run test:contract` for API route contract tests or `npm run test:unit` for rubric unit tests.

`npm run find-first-transfer`
: Scans blocks upward from a hardcoded starting point until a block with transfers is found.

`npm run test:rpc`
: Verifies the RPC connection and prints basic network information.

`npm run test:db-snapshot`
: Creates a JSON snapshot of parsed transfer-like records from a fixed block range.

`npm run cleanup:claims`
: Deletes old completed block claims.

## CLEANUP TIMER

The cleanup script in [src/cleanupBlockClaims.ts](src/cleanupBlockClaims.ts) is intended to run as a scheduled maintenance job. It deletes `completed` rows from `block_sync_claims` when `completed_at` is older than `PHANTASMA_CLAIM_CLEANUP_DAYS`.

### Linux Cron

Example weekly cron job:

```cron
0 3 * * 0 cd /opt/apps/PhantasmaMaps-api && PHANTASMA_CLAIM_CLEANUP_DAYS=2 /usr/bin/npm run cleanup:claims >> /var/log/phantasma-cleanup.log 2>&1
```

This runs every Sunday at 03:00.

### systemd Service And Timer

Service file:

```ini
# /etc/systemd/system/phantasma-cleanup.service
[Unit]
Description=Phantasma block_sync_claims cleanup job
After=network.target

[Service]
Type=oneshot
WorkingDirectory=/opt/apps/PhantasmaMaps-api
Environment=PHANTASMA_CLAIM_CLEANUP_DAYS=2
ExecStart=/usr/bin/npm run cleanup:claims
User=root
```

Timer file:

```ini
# /etc/systemd/system/phantasma-cleanup.timer
[Unit]
Description=Run Phantasma cleanup weekly

[Timer]
OnCalendar=Sun 03:00
Persistent=true

[Install]
WantedBy=timers.target
```

Enable and verify:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now phantasma-cleanup.timer
sudo systemctl status phantasma-cleanup.timer
sudo systemctl list-timers --all | grep phantasma-cleanup
```

Manual test:

```bash
sudo systemctl start phantasma-cleanup.service
journalctl -u phantasma-cleanup.service -n 100 --no-pager
```

Operational note: verify the `npm` path on the server with `which npm`. If it is not `/usr/bin/npm`, update `ExecStart` accordingly.

## DEPLOYMENT

### Local Node Process

1. Install dependencies with `npm install`.
2. Populate `.env` with a reachable PostgreSQL database and RPC URLs.
3. Apply the SQL migrations manually.
4. Start the API with `npm run api`.
5. Start a sync worker separately with `npm run sync` or `npm run backfill`.

The API process is read-only. Keeping the HTTP server running does not ingest new blocks by itself. A worker process must also be running if new chain activity should appear in the database.

### Production Startup and Browser Access

For a source-based deployment, keep `src/`, `scripts/`, and the package manifests, then run:

```bash
npm ci --omit=dev --ignore-scripts
npm start
```

This skips unused SDK Ledger/USB install scripts. It does not require committed
`node_modules/` or `dist/`. For a bundled deployment, install development dependencies
in the build stage, run `npm run build`, and use `npm run start:prod` in the runtime
stage instead. Do not prune development dependencies before building.

Set `NODE_ENV=production` and configure exact browser origins (scheme, hostname,
and optional port; no path or trailing slash), for example:

```text
PHANTASMA_API_CORS_ORIGINS=https://maps.example.com,https://preview.example.com
```

An unset allowlist remains permissive for compatibility and emits a startup warning.
Configured origins control browser access to responses, not access by non-browser
clients. CORS is not authentication or denial-of-service protection.

Apply traffic limits at the reverse proxy or CDN using its verified client IP,
and prevent clients from bypassing that ingress if those limits are relied on.
Do not blindly trust forwarded IP headers. An in-app limiter needs a trusted-proxy
configuration matched to the deployment topology. Keep public chain queries public;
any future private or administrative endpoints need server-side authentication,
not an API key embedded in the frontend bundle.

### Docker Image

The repository includes [Dockerfile](Dockerfile). It:

- uses a two-stage `node:22-bookworm-slim` build
- installs with `npm ci --ignore-scripts` to skip unused SDK Ledger/USB native builds
- bundles `src/startApiServer.ts` and `src/backfill.ts` with esbuild (`npm run build`) in the build stage
- ships only the self-contained `dist/` bundles in the runtime image (no `node_modules`, no TypeScript toolchain)
- runs as the unprivileged `node` user
- exposes port `3000`
- defaults to `node dist/startApiServer.js`, so `SIGTERM` reaches the API directly and triggers a graceful shutdown

`.env` files are excluded from the build context; pass configuration at runtime with `--env-file` or platform environment variables.

Build the image:

```bash
docker build -t phantasmamaps-api .
```

Run the API container:

```bash
docker run --rm --init -p 3000:3000 --env-file .env phantasmamaps-api
```

Run a one-off sync job from the same image:

```bash
docker run --rm --init --env-file .env phantasmamaps-api node dist/backfill.js
```

### Docker Compose

The repository includes [docker-compose.yml](docker-compose.yml) with three services:

- `api`: long-running HTTP server on port `3000`, with a `/health` container healthcheck
- `backfill`: one-shot historical sync job under the `jobs` profile
- `sync`: one-shot incremental sync job under the `jobs` profile

All services run with `init: true` so signals are forwarded and zombie processes are reaped.

Start the API service:

```bash
docker compose up --build api
```

Run a one-off incremental sync job:

```bash
docker compose --profile jobs run --rm sync
```

Run a one-off backfill job:

```bash
docker compose --profile jobs run --rm backfill
```

Important deployment note: the compose file does not provision PostgreSQL. The containers expect an external database reachable through `.env`.

### Production Notes

- Keep API and worker processes separate so API restarts do not interrupt ingestion.
- Tune `PHANTASMA_SYNC_WORKER_COUNT`, `PHANTASMA_RPC_BLOCK_MAX_CONCURRENT`, and `PHANTASMA_RPC_METADATA_MAX_CONCURRENT` conservatively before scaling up.
- Set `PHANTASMA_SYNC_CLAIM_STALE_AFTER_SECONDS` to a value that matches expected block processing time so abandoned claims recover promptly.
- Backups matter because `transactions`, `edges`, and `nodes` are the durable derived state for the API.

## HTTP API

### `GET /live` and `GET /openapi.json`

- `GET /live`: lightweight liveness probe returning `{ ok: true }` without querying PostgreSQL.
- `GET /openapi.json`: serves the embedded OpenAPI specification JSON.

### `GET /health`

Returns `{ ok: true }` when the API can reach PostgreSQL.

Example request:

```bash
curl http://localhost:3000/health
```

Example response:

```json
{
  "ok": true
}
```

### `GET /sync-status`

Returns all rows from `sync_state`, including the synthetic `__chain__` checkpoint.

Example request:

```bash
curl http://localhost:3000/sync-status
```

Example response:

```json
{
  "items": [
    {
      "tokenSymbol": "__chain__",
      "lastBlockHeight": 8681520,
      "updatedAt": "2026-04-08T09:40:12.000Z",
      "metadata": null
    },
    {
      "tokenSymbol": "SOUL",
      "lastBlockHeight": 8681520,
      "updatedAt": "2026-04-08T09:40:12.000Z",
      "metadata": null
    }
  ],
  "chainHeadBlockHeight": 8681544
}
```

### `GET /sync-claims`

Returns block claim status summary and rows.

Query parameters:

- `status`: comma-separated statuses.
- `fromBlock`: inclusive lower block bound.
- `toBlock`: inclusive upper block bound.
- `limit`: row cap.

Example request:

```bash
curl "http://localhost:3000/sync-claims?status=claimed,failed&fromBlock=8681400&limit=20"
```

Example response:

```json
{
  "summary": {
    "pending": 0,
    "claimed": 1,
    "completed": 120,
    "failed": 2,
    "exhausted": 0,
    "retryBlocked": 1,
    "nextRetryAt": "2026-04-08T09:45:00.000Z"
  },
  "items": [
    {
      "blockHeight": 8681444,
      "status": "claimed",
      "claimedBy": "12345:2:worker-uuid",
      "claimedAt": "2026-04-08T09:42:00.000Z",
      "completedAt": null,
      "attemptCount": 1,
      "error": null,
      "createdAt": "2026-04-08T09:35:00.000Z",
      "updatedAt": "2026-04-08T09:42:00.000Z",
      "nextRetryAt": null,
      "retryBlocked": false,
      "exhausted": false
    }
  ]
}
```

### `GET /tokens`

Returns distinct token symbols available in stored transactions, along with optional `iconTokens` (symbols with cached icon assets) and `saturnTokens` (tracked symbols also listed on Saturn DEX).

Example request:

```bash
curl http://localhost:3000/tokens
```

Example response:

```json
{
  "items": ["BNB", "KCAL", "SOUL"],
  "iconTokens": ["KCAL", "SOUL"],
  "saturnTokens": ["KCAL", "SOUL"]
}
```

### `GET /tokens/:tokenSymbol/icon`

Serves a cached token logo image for `:tokenSymbol` when available.

### `GET /tokens/:tokenSymbol/activity/:address`

Returns 30-day (configurable `days=1..365`, default `30`) daily activity buckets and directional flow breakdown for a wallet in a given token, backed by `wallet_daily_activity` and `transactions`.

### `GET /tokens/:tokenSymbol/wallet-intel/:address`

Returns combined wallet intelligence for a wallet in `:tokenSymbol`:

- Network centrality metrics (`degree`, `centralityScore`, `centralityRank`, inbound/outbound/mutual partner counts).
- Cross-token portfolio holdings (`alsoHolds`) across all tracked tokens held by that address.
- Label audit trail (`labelHistory`) from `node_label_history` (excluding redundant same-label re-affirmations).

### `GET /saturn/trades`

Returns recent Saturn DEX trades (`token` or `tokenSymbol` optional filter, `limit=1..50`, default `20`). Queries SaturnX first and falls back to on-chain transfers involving `SATURN_POOL_ADDRESSES` (`source: "saturnx" | "onchain"`).

### `GET /tokens/:tokenSymbol/metadata`

Returns one token metadata record or `404` if absent.

Example request:

```bash
curl http://localhost:3000/tokens/SOUL/metadata
```

Example response:

```json
{
  "tokenSymbol": "SOUL",
  "name": "Phantasma Stake",
  "decimals": 8,
  "currentSupplyRaw": "124512345678900000",
  "currentSupplyNormalized": "1245123456.789",
  "maxSupplyRaw": "1000000000000000000",
  "maxSupplyNormalized": "10000000000",
  "flags": {
    "isBurnable": true,
    "isFungible": true,
    "isFinite": true,
    "isTransferable": true
  },
  "metadata": {},
  "updatedAt": "2026-04-08T09:40:12.000Z"
}
```

### `GET /prices/:tokenSymbol`

Returns the cached USD quote for a token. When no source has a price (for
example NFTs), `priceUsd` and `source` are `null`. `priceChange24h` is `null`
when the winning sources do not provide 24h movement.

Example request:

```bash
curl http://localhost:3000/prices/KCAL
```

Example `data` payload:

```json
{
  "tokenSymbol": "KCAL",
  "priceUsd": 2.4738e-8,
  "priceChange24h": null,
  "source": "coingecko",
  "fetchedAt": "2026-10-09T13:58:41.793Z",
  "stale": false
}
```

### `GET /tokens/:tokenSymbol/top-holders`

Returns top holders by net balance.

Query parameters:

- `limit`: maximum returned holders, capped at `100`.

Example request:

```bash
curl "http://localhost:3000/tokens/SOUL/top-holders?limit=5"
```

Example response:

```json
{
  "tokenSymbol": "SOUL",
  "limit": 5,
  "items": [
    {
      "address": "P2KExampleAddress",
      "tokenSymbol": "SOUL",
      "netBalance": "502341230000"
    }
  ]
}
```

### `GET /labels/nodes`

Returns paginated labeled nodes with optional filters and score snapshots.

Query parameters:

- `tokenSymbol`: optional token symbol.
- `label`: optional exact label filter.
- `labelType`: optional exact label type filter.
- `labelSource`: optional exact source filter.
- `minConfidence`: optional lower bound in range `0..1`.
- `maxConfidence`: optional upper bound in range `0..1`.
- `updatedSince`: optional UTC ISO datetime lower bound on label update time.
- `windowDays`: optional score snapshot window, default `30`.
- `page`: optional page number, default `1`.
- `pageSize`: optional page size, clamped by API max page size.

Example request:

```bash
curl "http://localhost:3000/labels/nodes?tokenSymbol=SOUL&labelSource=heuristic_rubric_v1&minConfidence=0.8&page=1&pageSize=25"
```

Example response:

```json
{
  "page": 1,
  "pageSize": 25,
  "total": 9,
  "appliedFilters": {
    "tokenSymbol": "SOUL",
    "labelSource": "heuristic_rubric_v1",
    "minConfidence": 0.8,
    "windowDays": 30
  },
  "items": [
    {
      "tokenSymbol": "SOUL",
      "address": "P2KExampleAddress",
      "label": "Hub",
      "labelType": "hub",
      "labelSource": "heuristic_rubric_v1",
      "labelVersion": "label-rubric-v2",
      "labelConfidence": 0.92,
      "labelUpdatedAt": "2026-05-27T00:20:15.445Z",
      "labelEvidence": {},
      "scoreSnapshot": {
        "windowDays": 30,
        "inTxCount": 80,
        "outTxCount": 74,
        "inUniqueCounterparties": 38,
        "outUniqueCounterparties": 42,
        "inVolume": 1200.5,
        "outVolume": 1180.3,
        "inPercentRank": 0.99,
        "outPercentRank": 0.98,
        "inZScoreLog": 2.7,
        "outZScoreLog": 2.6,
        "inMadScoreLog": 3.2,
        "outMadScoreLog": 3.1,
        "computedAt": "2026-05-27T00:20:10.000Z"
      }
    }
  ]
}
```

### `GET /graph/token/:tokenSymbol`

Returns the full stored graph for a token up to the configured edge cap.

`edgeLimit` may request a smaller positive edge cap. It is included in the cache
key and remains an upper bound if a degraded query is used. Values above
`PHANTASMA_TOKEN_GRAPH_MAX_EDGES` are rejected.

Example request:

```bash
curl http://localhost:3000/graph/token/SOUL
```

Example response:

```json
{
  "tokenSymbol": "SOUL",
  "rootAddress": "",
  "depth": 0,
  "nodes": [
    {
      "address": "P2KExampleFrom",
      "tokenSymbol": "SOUL",
      "balance": "1200000000",
      "balanceNormalized": "12",
      "label": null,
      "metadata": null
    }
  ],
  "edges": [
    {
      "id": "8681520-0",
      "tokenSymbol": "SOUL",
      "fromAddress": "P2KExampleFrom",
      "toAddress": "P2KExampleTo",
      "amount": "100000000",
      "amountNormalized": "1",
      "txHash": "0xexample",
      "eventIndex": 0,
      "metadata": {}
    }
  ]
}
```

### `GET /graph/address/:address`

Returns an address-centered subgraph.

Query parameters:

- `token`: required token symbol.
- `depth`: traversal depth.
- `edgeLimit`: edge cap.

Example request:

```bash
curl "http://localhost:3000/graph/address/P2KExampleAddress?token=SOUL&depth=2&edgeLimit=250"
```

Example response:

```json
{
  "tokenSymbol": "SOUL",
  "rootAddress": "P2KExampleAddress",
  "depth": 2,
  "nodes": [
    {
      "address": "P2KExampleAddress",
      "tokenSymbol": "SOUL",
      "balance": "4200000000",
      "balanceNormalized": "42",
      "label": null,
      "metadata": null
    }
  ],
  "edges": [
    {
      "id": "8681520-0",
      "tokenSymbol": "SOUL",
      "fromAddress": "P2KNeighborA",
      "toAddress": "P2KExampleAddress",
      "amount": "100000000",
      "amountNormalized": "1",
      "txHash": "0xexample",
      "eventIndex": 0,
      "metadata": {}
    }
  ]
}
```

### `GET /graph/token/:tokenSymbol/staged` and `GET /graph/token/:tokenSymbol/max`

- `/graph/token/:tokenSymbol/staged`: returns staged core/expanded token graph slices capped via `PHANTASMA_TOKEN_GRAPH_STAGE_BASE_EDGE_LIMIT`.
- `/graph/token/:tokenSymbol/max`: returns the maximum permitted full-token edge budget.

### `GET /graph/address/:address/staged`

Returns staged address subgraph payloads (initial core capped at `PHANTASMA_GRAPH_STAGE_CORE_EDGE_LIMIT`) for progressive UI rendering.

### `GET /connections/address/:address`

Returns direct counterparty connections for `:address` (requires `token` query parameter), enriched with directional flow stats joined over indexed `public.transactions` (`event_kind = 'transfer'`): `sentVolume`, `receivedVolume`, `sentCount`, and `receivedCount` per counterparty.

### `GET /trace/paths`

Traces directed multi-hop fund flows from `from` to `to` within `token`:

- Query parameters: `token`, `from`, `to` (required), `maxHops` (`1..8`, default `5`), `limit` (`1..100`, default `20`).

### `GET /search` and `GET /wallets/summary`

- `GET /search?token=:symbol&q=:query&limit=:limit`: searches matching holder addresses/labels (`q` length `2..128`, `limit` `1..25`).
- `GET /wallets/summary?token=:symbol&addresses=a,b&windowDays=7`: returns activity and balance summaries for up to 25 unique addresses (`windowDays` `1..365`).

### Analytics & Precomputed Views

- `GET /analytics/tokens/:tokenSymbol/health?days=30` (`1..365`): returns Nakamoto coefficient, HHI concentration index, Gini coefficient, daily mint/burn/net issuance (excluding `gas_fee`), holder size bands, dormancy/HODL waves, and daily/annualized velocity.
- `GET /analytics/tokens/:tokenSymbol/flows?days=30&limit=30` (`days` `1..365`, `limit` `5..100`): returns Saturn DEX buy/sell volume and swappers, exchange & treasury net flows, entity category breakdown, and whale alert feed.
- `GET /analytics/tokens/:tokenSymbol/network?includeContracts=false&limit=15` (`limit` `5..50`): returns cross-token holder overlap, recent label transitions (`Hub -> Hub` re-affirmations excluded), network centrality & key hubs, and multi-token whales.
- `GET /analytics/tokens/:tokenSymbol/timeseries?days=90` (`1..3650`): returns `token_daily_metrics` time series.
- `GET /analytics/tokens/:tokenSymbol/top-movers?windowDays=7&limit=20` (`windowDays` `1..365`, `limit` `1..200`): returns largest balance deltas over the window.
- `GET /analytics/tokens/:tokenSymbol/highlights`: returns 24h top movers and trailing 8-day highlights.
- `GET /precomputed/tokens/:tokenSymbol/overview` & `POST /analytics/tokens/:tokenSymbol/refresh`: reads/refreshes persisted `api_precomputed_views` payloads.

### `GET /transactions`

Returns paginated transaction data. `total` counts all matching grouped
transactions, including when the requested page is empty.

Database `TIMESTAMP` values are interpreted as UTC and JavaScript dates are sent
in UTC, independent of the Node host timezone. Configure the database timezone
as UTC as well. This does not rewrite historical timestamps that may already
have been stored in local time.

Query parameters:

- `token`: optional token symbol.
- `address`: optional source or destination address.
- `dir`: optional direction relative to `address`. Allowed values: `from` or `to`.
- `counterparty`: optional partial match for the opposite address.
- `eventKind`: optional event-kind filter (`transfer`, `mint`, `burn`, `gas_fee`, or `all`).
- `includeGasFees`: optional boolean (`true`/`1`). Defaults to `false`, excluding `event_kind = 'gas_fee'` KCAL noise from standard transfer listings.
- `startTime`: optional inclusive UTC ISO datetime lower bound.
- `endTime`: optional inclusive UTC ISO datetime upper bound.
- `minAmount`: optional inclusive lower bound on `amountNormalized`.
- `maxAmount`: optional inclusive upper bound on `amountNormalized`.
- `minUsd`: optional inclusive lower USD bound. Requires `usdRateNow`.
- `maxUsd`: optional inclusive upper USD bound. Requires `usdRateNow`.
- `usdRateNow`: optional USD rate used for USD filters (`amountNormalized * usdRateNow`).
- `sortBy`: optional sort key. Allowed values: `amount` or `usd`.
- `sortDir`: optional sort direction. Allowed values: `asc` or `desc`.
- `fromBlock`: inclusive lower block bound.
- `toBlock`: inclusive upper block bound.
- `page`: page number.
- `pageSize`: page size.

Example request:

```bash
curl "http://localhost:3000/transactions?token=SOUL&address=P2KExampleAddress&dir=from&counterparty=P2K&startTime=2026-01-01T00:00:00.000Z&endTime=2026-12-31T23:59:59.000Z&minAmount=1&maxAmount=10000&sortBy=usd&sortDir=desc&page=1&pageSize=100"
```

Example response:

```json
{
  "page": 1,
  "pageSize": 100,
  "total": 184,
  "appliedFilters": {
    "token": "SOUL",
    "address": "P2KExampleAddress",
    "dir": "from",
    "counterparty": "P2K",
    "startTime": "2026-01-01T00:00:00.000Z",
    "endTime": "2026-12-31T23:59:59.000Z",
    "minAmount": 1,
    "sortBy": "usd",
    "sortDir": "desc"
  },
  "items": [
    {
      "id": "101",
      "txHash": "0xexample",
      "eventIndex": null,
      "eventIndexes": [0, 1],
      "transferCount": 2,
      "tokenSymbol": "SOUL",
      "blockHeight": 8681520,
      "timestamp": "2026-04-08T09:38:00.000Z",
      "fromAddress": "P2KExampleFrom",
      "toAddress": "P2KExampleAddress",
      "amount": "250000000",
      "amountNormalized": "2.5",
      "metadata": []
    }
  ]
}
```

## DATABASE LAYOUT

### Core Tables

`nodes`
: Address and token scoped balance view.

`edges`
: Directed transfer relationships, typically one row per matched transfer event pair.

`transactions`
: Transfer ledger with block height, token, participants, `event_kind` (`transfer`, `mint`, `burn`, `gas_fee`), `related_address`, and optional raw metadata.

`token_metadata`
: Token decimals, supply, flags, and raw token metadata.

`sync_state`
: Per-token and chain-level sync checkpoints.

`block_sync_claims`
: Worker coordination table with `pending`, `claimed`, `completed`, and `failed` states.

### Analytics, Labeling & Cache Tables

`address_connections`
: Materialized direct counterparty summaries (`address`, `counterparty`, transaction counts and volume). Directional flows are joined dynamically against `transactions`.

`token_daily_metrics`
: Daily token metrics including gas-fee separation (`gas_fee_count`, `gas_fee_volume` from `018`) and health metrics (`minted_amount`, `burned_amount`, `net_issuance`, `nakamoto_coefficient`, `hhi_index` from `020`).

`wallet_daily_activity`
: Per-wallet daily send/receive transfer counts and volumes used for activity sparklines and top-mover windows.

`node_label_scores` & `node_label_history`
: Heuristic scoring snapshots (`label-rubric-v2`) and immutable label transition audit trail.

`api_query_cache` & `api_precomputed_views`
: Persistent TTL-backed query cache and precomputed overview payloads.

### Migration Files

`sql/migrations/001_init.sql`
: Creates `graph_versions`, `nodes`, and `edges`.

`sql/migrations/002_transactions.sql`
: Creates `transactions` and its uniqueness/indexing strategy.

`sql/migrations/003_sync_state.sql`
: Creates `sync_state` for checkpoint tracking.

`sql/migrations/004_token_metadata.sql`
: Creates `token_metadata`.

`sql/maintenance/004_truncate_all.sql`
: Development utility to truncate graph, transaction, and sync tables.

`sql/migrations/005_nodes_balance_normalized.sql`
: Adds normalized node balances.

`sql/migrations/006_edges_amount_normalized.sql`
: Adds normalized edge amounts.

`sql/migrations/007_transactions_amount_normalized.sql`
: Adds normalized transaction amounts.

`sql/migrations/008_block_sync_claims.sql`
: Creates the distributed claim table used by workers.

`sql/migrations/009_performance_indexes.sql`
: Adds composite indexes for transaction, subgraph, and activity query paths.

`sql/migrations/010_address_connections.sql`
: Creates `address_connections` materialized counterparty summary table.

`sql/migrations/011_analytics_daily.sql`
: Creates `token_daily_metrics`, `wallet_daily_activity`, and supporting daily rollup structures.

`sql/migrations/012_labeling_support.sql`
: Adds label columns on `nodes` plus `node_label_scores` and `node_label_history`.

`sql/migrations/013_query_cache.sql`
: Creates `api_query_cache` for persistent response caching (can live in `CACHE_DATABASE_URL`).

`sql/migrations/014_transaction_event_kind.sql`
: Adds `event_kind` and `related_address` on `transactions` for mint/burn attribution.

`sql/migrations/015_graph_query_indexes.sql`
: Adds concurrent composite indexes on `edges` for staged graph hot paths.

`sql/migrations/016_api_precomputed_views.sql`
: Creates `api_precomputed_views` for persisted token overview payloads.

`sql/migrations/017_db_maintenance_and_index_cleanup.sql`
: Enables `pg_stat_statements`, tunes autovacuum on high-churn tables, and drops redundant legacy indexes.

`sql/migrations/018_gas_fee_separation.sql`
: Adds `gas_fee_count` and `gas_fee_volume` to `token_daily_metrics` and indexes non-transfer `event_kind` rows.

`sql/migrations/019_pg_cron_maintenance.sql`
: Schedules recurring `pg_cron` cache pruning and database maintenance jobs.

`sql/migrations/020_token_health_metrics.sql`
: Adds `minted_amount`, `burned_amount`, `net_issuance`, `nakamoto_coefficient`, and `hhi_index` to `token_daily_metrics`.

## OPERATIONAL MODEL

### Worker Claim Lifecycle

1. `seedBlockSyncClaims()` ensures the target range exists as rows.
2. `claimNextBlockHeight()` atomically picks the next eligible block, including stale `claimed` rows that have aged past `PHANTASMA_SYNC_CLAIM_STALE_AFTER_SECONDS`.
3. `processBlockHeight()` fetches and persists data for that block. While it runs, the worker renews its claim with `renewBlockSyncClaim()` (every ≤30 seconds) so slow, high-fan-out blocks such as airdrops are not reclaimed by stale or commit-gap recovery mid-flight.
4. `completeBlockSyncClaim()` marks success.
5. `failBlockSyncClaim()` marks failure and stores the error.
6. `advanceChainSyncHeightFromClaims()` moves `__chain__` to the highest contiguous completed block.
7. `resetStaleBlockSyncClaims()` still exists as a maintenance helper, but workers now reclaim stale rows directly in the claim query.

### RPC Scheduling

The client uses separate schedulers for block and metadata requests. Each scheduler enforces both concurrency limits and a minimum delay between request start times. This keeps the workers from flooding the RPC provider or burning CPU on uncontrolled request bursts.

### Token Amount Handling

Fungibility is determined from `token_metadata.flags.isFungible`. If a token is not explicitly marked fungible, the graph and transaction layers store amount fields as `1` and `1`. When fungible metadata is available, raw integer amounts are normalized according to the token's decimals.

### Chain Sync Height

The `__chain__` row in `sync_state` is not simply the highest completed block. It is the highest contiguous completed block. If block `N` is stuck in `claimed`, blocks `N+1` and above may complete, but `__chain__` will not advance beyond `N-1` until the gap is cleared or reset.

Stale-claim recovery is now handled directly by the claim path. When a worker asks for the next block, stale `claimed` rows are treated as claimable candidates before newer pending blocks, which prevents old abandoned work from permanently blocking contiguous chain advancement.

## DEVELOPER MANUAL

The full file-by-file function catalog was moved to [DEVELOPER_MANUAL.md](DEVELOPER_MANUAL.md). Use that document when you need symbol-level descriptions rather than operational guidance.

## OPERATOR RUNBOOK

### API Health Returns `500`

Symptoms:

- `GET /health` returns `500`
- API process starts but data endpoints fail

Checks:

1. Verify `DATABASE_URL` or the discrete `PG*` settings in `.env`.
2. Confirm the database is reachable from the host or container network.
3. Confirm `PGSSL=true` is set when your provider requires TLS.

Actions:

1. Run `npm run test:rpc` only if you also suspect RPC issues; it does not validate PostgreSQL.
2. Fix database connectivity first, then restart `npm run api`.

### `__chain__` Stops Advancing

Symptoms:

- `/sync-status` shows token rows moving but `__chain__` lags behind
- `/sync-claims` shows a low block stuck in `claimed` or repeatedly `failed`

Checks:

1. Call `/sync-claims?fromBlock=<stalled range>&limit=100`.
2. Look for the lowest non-`completed` block.
3. Check whether `PHANTASMA_SYNC_CLAIM_STALE_AFTER_SECONDS` is too large for your workload.

Actions:

1. Restart the worker only if it is still running old code and does not contain the direct stale-claim reclaim logic.
2. Reduce `PHANTASMA_SYNC_CLAIM_STALE_AFTER_SECONDS` if abandoned work is recovering too slowly.
3. If the row is `failed`, inspect the stored error and retry path rather than forcing chain height manually.
4. If the row is `claimed` but not yet stale, wait for the threshold or manually reset that specific row if you are certain the claiming worker died.

### Worker CPU Is Too High

Symptoms:

- Sync process consumes more CPU than expected
- RPC provider starts throttling or timing out

Checks:

1. Review `PHANTASMA_SYNC_WORKER_COUNT`.
2. Review `PHANTASMA_RPC_BLOCK_MAX_CONCURRENT` and `PHANTASMA_RPC_METADATA_MAX_CONCURRENT`.
3. Review `PHANTASMA_BLOCK_REQUEST_INTERVAL_MS` and `PHANTASMA_METADATA_REQUEST_INTERVAL_MS`.

Actions:

1. Lower worker count first.
2. Lower RPC concurrency second.
3. Increase request intervals if the host still spikes or the provider rate-limits you.

### Graph Responses Are Too Large

Symptoms:

- Graph endpoints return too much data
- API latency spikes on `/graph/address/...` or `/graph/token/...`

Checks:

1. Review `PHANTASMA_GRAPH_MAX_EDGES_PER_REQUEST`.
2. Review `PHANTASMA_TOKEN_GRAPH_MAX_EDGES`.
3. Review caller-supplied `depth` and `edgeLimit` values.

Actions:

1. Lower the configured graph caps.
2. Keep address graph depth at `1` or `2`.
3. Prefer paginated transaction lookups when graph traversal is not necessary.

### New Deployment Has Bad Derived Data

Symptoms:

- API responds but balances, amounts, or sync state look wrong after a deploy or repair

Checks:

1. Confirm migrations were applied in order.
2. Confirm workers finished running after the schema change.
3. Confirm token metadata and normalization jobs were run if your repair required them.

Actions:

1. Restore from backup if the deployment changed schema in an unsafe way.
2. If the schema is fine and the data is rebuildable, run [sql/maintenance/004_truncate_all.sql](sql/maintenance/004_truncate_all.sql) and then `npm run backfill`.
3. Run `npm run sync:nodes-normalized` when you need to refresh normalized balances and amounts without a full schema rollback.

## DEVELOPMENT NOTES

- Type checking is provided by `npm run check`.
- There is no migration runner in the repository; SQL files are intended to be applied manually or from external deployment tooling.
- The API is read-only; all write paths are worker and utility scripts.
- `sql/maintenance/004_truncate_all.sql` is destructive and intended for reset scenarios only.
- `src/cleanupBlockClaims.ts` currently defaults to a 2-day retention window unless `PHANTASMA_CLAIM_CLEANUP_DAYS` is overridden.

## SEE ALSO

- `phantasma-sdk-ts`
- PostgreSQL `jsonb` and indexing documentation
- Express 5 routing and middleware documentation
