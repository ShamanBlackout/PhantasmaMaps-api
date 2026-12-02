-- ============================================================
-- 017_db_maintenance_and_index_cleanup.sql
-- Safe database maintenance, observability, and cleanup of
-- verified zero-use / primary-key-duplicate legacy indexes.
-- Note: CONCURRENTLY and VACUUM statements must run outside
-- a multi-statement transaction block.
-- ============================================================

-- 1. Enable query performance observability
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- 2. Tune autovacuum on high-churn core tables so statistics and
--    dead tuples are maintained far earlier than the 20% default.
ALTER TABLE transactions SET (
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_analyze_scale_factor = 0.01
);

ALTER TABLE edges SET (
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_analyze_scale_factor = 0.01
);

-- 3. Drop verified 0-scan legacy indexes and exact PK-prefix duplicates
--    (keeps all migration-015 indexes guarded by verifyIndexes.ts)
DROP INDEX CONCURRENTLY IF EXISTS idx_tx_to_token_timestamp;
DROP INDEX CONCURRENTLY IF EXISTS idx_tx_from_token_timestamp;
DROP INDEX CONCURRENTLY IF EXISTS idx_tx_token_amount_normalized;
DROP INDEX CONCURRENTLY IF EXISTS idx_tx_token_fungible_timestamp;
DROP INDEX CONCURRENTLY IF EXISTS idx_edges_token_amount_normalized;
DROP INDEX CONCURRENTLY IF EXISTS idx_tx_from;
DROP INDEX CONCURRENTLY IF EXISTS idx_tx_to;
DROP INDEX CONCURRENTLY IF EXISTS idx_transactions_related_address;
DROP INDEX CONCURRENTLY IF EXISTS idx_wallet_daily_balances_token_address;
DROP INDEX CONCURRENTLY IF EXISTS idx_wallet_daily_activity_token_address;
DROP INDEX CONCURRENTLY IF EXISTS idx_address_connections_token_address;
DROP INDEX CONCURRENTLY IF EXISTS idx_node_label_scores_computed_at;
DROP INDEX CONCURRENTLY IF EXISTS idx_node_label_scores_candidate;
DROP INDEX CONCURRENTLY IF EXISTS idx_nodes_version;

-- 4. Prune completed block sync claims older than 7 days and expired cache rows
DELETE FROM block_sync_claims
 WHERE status = 'completed'
   AND completed_at < NOW() - INTERVAL '7 days';

DELETE FROM api_query_cache
 WHERE expires_at < NOW();

DELETE FROM api_precomputed_views
 WHERE expires_at < NOW() - INTERVAL '1 day';

-- 5. Rebuild bloated claims index and refresh planner stats/visibility maps
REINDEX TABLE CONCURRENTLY block_sync_claims;
VACUUM (ANALYZE) transactions;
VACUUM (ANALYZE) edges;
