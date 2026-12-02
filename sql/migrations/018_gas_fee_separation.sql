-- ============================================================
-- 018_gas_fee_separation.sql
-- Track gas fees separately from voluntary burns and transfers.
-- Note: CREATE INDEX CONCURRENTLY must run outside a transaction block.
-- ============================================================

ALTER TABLE token_daily_metrics
    ADD COLUMN IF NOT EXISTS gas_fee_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS gas_fee_volume NUMERIC NOT NULL DEFAULT 0;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tx_token_event_kind_non_transfer
    ON transactions(token_symbol, event_kind, timestamp DESC)
    WHERE event_kind <> 'transfer';
