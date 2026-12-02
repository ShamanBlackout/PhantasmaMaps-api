-- ============================================================
-- 019_pg_cron_maintenance.sql
-- Wire recurring in-database maintenance schedules via pg_cron.
-- Re-running cron.schedule(job_name, ...) updates existing named
-- jobs idempotently without creating duplicates.
-- ============================================================

CREATE EXTENSION IF NOT EXISTS pg_cron;

-- 1. Daily expired cache purge (03:15 UTC)
SELECT cron.schedule(
  'phantasma-prune-expired-cache',
  '15 3 * * *',
  $$
    DO $job$
    BEGIN
      DELETE FROM public.api_query_cache
       WHERE expires_at < NOW();
      DELETE FROM public.api_precomputed_views
       WHERE expires_at < NOW() - INTERVAL '1 day';
    END
    $job$;
  $$
);

-- 2. Weekly completed block_sync_claims cleanup (Sunday 03:30 UTC)
SELECT cron.schedule(
  'phantasma-prune-completed-sync-claims',
  '30 3 * * 0',
  $$
    DELETE FROM public.block_sync_claims
     WHERE status = 'completed'
       AND (completed_at IS NULL OR completed_at < NOW() - INTERVAL '7 days');
  $$
);

-- 3. Monthly non-blocking reindex on high-churn claims table (1st of month 04:00 UTC)
SELECT cron.schedule(
  'phantasma-reindex-sync-claims',
  '0 4 1 * *',
  $$REINDEX TABLE CONCURRENTLY public.block_sync_claims;$$
);

-- 4. Weekly pg_cron run history retention (Sunday 04:30 UTC, keep 30 days)
SELECT cron.schedule(
  'phantasma-prune-cron-run-history',
  '30 4 * * 0',
  $$DELETE FROM cron.job_run_details WHERE end_time < NOW() - INTERVAL '30 days';$$
);
