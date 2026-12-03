-- ============================================================
-- 020_token_health_metrics.sql
-- Persist daily mint/burn/net issuance, Nakamoto coefficient,
-- and HHI concentration index on token_daily_metrics.
-- ============================================================

ALTER TABLE token_daily_metrics
    ADD COLUMN IF NOT EXISTS minted_amount NUMERIC NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS burned_amount NUMERIC NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS net_issuance NUMERIC NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS nakamoto_coefficient INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS hhi_index NUMERIC NOT NULL DEFAULT 0;
