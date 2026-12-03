# PhantasmaMaps API — Backend Workspace Rules

## Data & Analytics Invariants
- **KCAL Gas-Fee Separation:**
  - `KCAL` `TokenBurn` matching `GasPayment` is stored with `event_kind = 'gas_fee'`.
  - Include `gas_fee` in balance ledgers (`wallet_daily_balances`, `getTokenTopMovers`), but **exclude** it from `wallet_daily_activity`, `active_wallet_count`, `token_daily_metrics.transfer_volume`, `GET /transactions` by default (unless `includeGasFees=true` or `eventKind=gas_fee`), and `getAddressActivity` (`COALESCE(event_kind, 'transfer') <> 'gas_fee'`).
- **Ping-Pong Dust Filter:** Preserve `isIgnoredDustPingPongTransfer` in `src/transferParser.ts` and do not re-introduce those transfers into queries or rollups.
- **30-Day Activity & Timezones:** Use `wallet_daily_activity` first in `getAddressActivity`, falling back to explicit UTC `date_trunc('day', timestamp AT TIME ZONE 'UTC')` on `public.transactions`.
- **Database Indexes:** Never drop or alter indexes required by `scripts/verifyIndexes.ts`. Run `npm run verify:indexes` after any migration changing tables/indexes.

## Testing, Concurrency & Safety Guardrails
- **Cache Unit Tests:** Always pass `{ persist: false }` to `cacheMiddleware` in unit/contract tests (`src/responseCache.ts`) so tests do not open live `pg.Pool` (`min: 2`) sockets or hang.
- **Validation Error Codes:** Any new `ApiError` code string (e.g., `EVENT_KIND_INVALID`) must be added to `ApiErrorCode` in `src/http/apiError.ts` before use in routes.
- **CLI & Worker Scripts (`src/labelingDryRun.ts`, `src/monthlyLabelingScheduler.ts`):**
  - Keep CLI entrypoints guarded behind `isDirectCliInvocation` so importing pipeline functions from `backfill.ts` or tests never auto-executes or closes `databasePool`.
  - Release PostgreSQL session advisory locks (`pg_advisory_unlock`) in `finally` on the exact `PoolClient` that acquired `pg_try_advisory_lock`.
- **Verification & Environment:**
  - Verify backend changes with `npm run check`, `npm test`, and `npm run build` (esbuild bundles `startApiServer.ts` and `backfill.ts`).
  - Use `Select-String` in PowerShell (not `rg`) and pass single-quoted here-strings when running inline node/tsx snippets. Note that `apiops.saturnx.cc` may fail TLS locally due to ISP filtering; unit/contract tests must mock `fetch`.
