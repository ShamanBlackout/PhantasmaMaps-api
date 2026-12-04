# PhantasmaMaps API — Backend Workspace Rules

## Data & Analytics Invariants
- **KCAL Gas-Fee Separation:**
  - `KCAL` `TokenBurn` matching `GasPayment` is stored with `event_kind = 'gas_fee'`.
  - Include `gas_fee` in balance ledgers (`wallet_daily_balances`, `getTokenTopMovers`), but **exclude** it from `wallet_daily_activity`, `active_wallet_count`, `token_daily_metrics.transfer_volume`, `GET /transactions` by default (unless `includeGasFees=true` or `eventKind=gas_fee`), and `getAddressActivity` (`COALESCE(event_kind, 'transfer') <> 'gas_fee'`).
- **Ping-Pong Dust Filter:** Preserve `isIgnoredDustPingPongTransfer` in `src/transferParser.ts` and do not re-introduce those transfers into queries or rollups.
- **30-Day Activity & Timezones:** Use `wallet_daily_activity` first in `getAddressActivity`, falling back to explicit UTC `date_trunc('day', timestamp AT TIME ZONE 'UTC')` on `public.transactions`.
- **Database Indexes:** Never drop or alter indexes required by `scripts/verifyIndexes.ts`. Run `npm run verify:indexes` after any migration changing tables/indexes.
- **Schema Verification & Additive Migrations:** Never assume derived API fields exist as SQL columns (`token_metadata` has `current_supply_normalized`, NOT `holder_count`; holder balances live in `public.nodes`, NOT `public.balances`). Verify column names against `sql/migrations/` or `information_schema.columns` before writing SQL, and guard writes to newly migrated columns (e.g., `020_token_health_metrics.sql`) with an `information_schema.columns` check so runtime code stays safe before DDL is applied.
- **UTC `TIMESTAMP` Bucketing:** `transactions.timestamp` is `TIMESTAMP WITHOUT TIME ZONE` storing UTC instants — bucket dates with `TO_CHAR(timestamp::date, 'YYYY-MM-DD')` rather than `(timestamp AT TIME ZONE 'UTC')::date` so midnight UTC events (such as monthly `SOUL` mints) never shift dates on non-UTC Postgres sessions.
- **Saturn On-Chain Fallback:** Because `apiops.saturnx.cc` may fail TLS locally, any Saturn integration (`saturnTradesService`, `tokenPriceService.getSaturnListedTokens`) must fall back to indexed PostgreSQL `SATURN_POOL_ADDRESSES` + `P2K%` transfers.
- **Directional Connections vs. Symmetric `address_connections`:** `public.address_connections` stores undirected pair totals with no transfer direction. Whenever an endpoint needs edge direction (e.g., `getAddressConnections`), compute `sentVolume`/`receivedVolume`/`sentCount`/`receivedCount` by joining a `UNION ALL` over `public.transactions` (`event_kind = 'transfer'`, separate `from_address = $2` and `to_address = $2` branches rather than `OR` so `idx_tx_token_from_time` and `idx_tx_token_to_time` are used).
- **Label Transition Filtering (`node_label_history`):** Monthly labeling runs insert re-affirmation rows where `previous_label = new_label` (e.g., `Hub → Hub`). Queries surfacing role shifts (`getTokenNetworkAnalytics`, `getWalletIntel`) must filter with `COALESCE(previous_label_type, '') IS DISTINCT FROM COALESCE(new_label_type, '') OR COALESCE(previous_label, '') IS DISTINCT FROM COALESCE(new_label, '')`.

## Testing, Concurrency & Safety Guardrails
- **Cache Unit Tests:** Always pass `{ persist: false }` to `cacheMiddleware` in unit/contract tests (`src/responseCache.ts`) so tests do not open live `pg.Pool` (`min: 2`) sockets or hang.
- **Validation Error Codes:** Any new `ApiError` code string (e.g., `EVENT_KIND_INVALID`) must be added to `ApiErrorCode` in `src/http/apiError.ts` before use in routes.
- **CLI & Worker Scripts (`src/labelingDryRun.ts`, `src/monthlyLabelingScheduler.ts`):**
  - Keep CLI entrypoints guarded behind `isDirectCliInvocation` so importing pipeline functions from `backfill.ts` or tests never auto-executes or closes `databasePool`.
  - Release PostgreSQL session advisory locks (`pg_advisory_unlock`) in `finally` on the exact `PoolClient` that acquired `pg_try_advisory_lock`.
- **Verification & Environment:**
  - Verify backend changes with `npm run check`, `npm test`, and `npm run build` (esbuild bundles `startApiServer.ts` and `backfill.ts`).
  - Use `Select-String` in PowerShell (not `rg`) and pass single-quoted here-strings when running inline node/tsx snippets. Note that `apiops.saturnx.cc` may fail TLS locally due to ISP filtering; unit/contract tests must mock `fetch`.
  - Wrap inline `node ./node_modules/tsx/dist/cli.mjs -e` scripts in `(async () => { ... })()` (top-level `await` fails in CJS mode) and never kill or restart the user's externally running API server process without asking.
