import { type QueryResultRow } from "pg";
import {
  type TokenCentralityNodeRecord,
  type TokenDailyMetricsRecord,
  type TokenDexFlowDayRecord,
  type TokenDormancyBandKey,
  type TokenDormancyBandRecord,
  type TokenExchangeFlowDayRecord,
  type TokenFlowAnalyticsRecord,
  type TokenFlowEntityRecord,
  type TokenHealthAnalyticsRecord,
  type TokenHolderBandKey,
  type TokenHolderBandRecord,
  type TokenIssuanceDayRecord,
  type TokenLabelTransitionRecord,
  type TokenMultiTokenWhaleRecord,
  type TokenNetworkAnalyticsRecord,
  type TokenOverlapPairRecord,
  type TokenTopMoverRecord,
  type TokenVelocityDayRecord,
  type TokenWhaleTransferCategory,
  type TokenWhaleTransferRecord,
  type WalletIntelRecord,
  type WalletPortfolioHoldingRecord,
} from "../phantasma.types";
import { parseSaturnPoolAddresses } from "../saturnTradesService";
import { databasePool, withDatabaseTransaction } from "./connection";
import { getAvailableTokens } from "./graphQueries";

const WALLET_ADDRESS_REGEX = "^[PS][a-zA-Z0-9]{20,}$";
const USER_WALLET_ADDRESS_REGEX = "^P[a-zA-Z0-9]{20,}$";
const NULL_BURN_ADDRESS = "S1111111111111111111111111111111111";
const WHALE_THRESHOLD_PCT = 0.05;
const FALLBACK_WHALE_FEED_MIN_ROWS = 10;

type SqlQueryFn = (
  text: string,
  params?: unknown[],
) => Promise<{ rows: QueryResultRow[]; rowCount?: number | null }>;

function normalizeBucketDate(bucketDate: Date): string {
  const year = bucketDate.getUTCFullYear();
  const month = String(bucketDate.getUTCMonth() + 1).padStart(2, "0");
  const day = String(bucketDate.getUTCDate()).padStart(2, "0");
  return `${year}-${month}-${day}`;
}

function mapTokenDailyMetricsRow(row: QueryResultRow): TokenDailyMetricsRecord {
  return {
    tokenSymbol: String(row.token_symbol),
    bucketDate: String(row.bucket_date),
    holderCount: Number(row.holder_count ?? 0),
    newHolderCount: Number(row.new_holder_count ?? 0),
    lostHolderCount: Number(row.lost_holder_count ?? 0),
    activeWalletCount: Number(row.active_wallet_count ?? 0),
    transactionCount: Number(row.transaction_count ?? 0),
    transferVolume: Number(row.transfer_volume ?? 0),
    currentSupply: Number(row.current_supply ?? 0),
    top10Share: Number(row.top10_share ?? 0),
    top50Share: Number(row.top50_share ?? 0),
    topWalletShare: Number(row.top_wallet_share ?? 0),
    giniCoefficient: Number(row.gini_coefficient ?? 0),
    medianTransferAmount: Number(row.median_transfer_amount ?? 0),
    avgTransferAmount: Number(row.avg_transfer_amount ?? 0),
    gasFeeCount: Number(row.gas_fee_count ?? 0),
    gasFeeVolume: Number(row.gas_fee_volume ?? 0),
    updatedAt: row.updated_at ? new Date(row.updated_at) : null,
  };
}

function mapTokenTopMoverRow(row: QueryResultRow): TokenTopMoverRecord {
  return {
    tokenSymbol: String(row.token_symbol),
    address: String(row.address),
    label: row.label ? String(row.label) : null,
    labelType: row.label_type ? String(row.label_type) : null,
    labelSource: row.label_source ? String(row.label_source) : null,
    labelConfidence:
      row.label_confidence === null || row.label_confidence === undefined
        ? null
        : Number(row.label_confidence),
    latestDate: String(row.latest_date),
    baselineDate: String(row.baseline_date),
    latestBalance: Number(row.latest_balance ?? 0),
    baselineBalance: Number(row.baseline_balance ?? 0),
    deltaBalance: Number(row.delta_balance ?? 0),
    deltaPct:
      row.delta_pct === null || row.delta_pct === undefined
        ? null
        : Number(row.delta_pct),
  };
}

export async function refreshTokenAnalyticsForDate(
  tokenSymbol: string,
  bucketDate = new Date(),
): Promise<void> {
  const normalizedBucketDate = normalizeBucketDate(bucketDate);

  await withDatabaseTransaction(async (client) => {
    await client.query(
      `DELETE FROM wallet_daily_balances
        WHERE token_symbol = $1
          AND bucket_date = $2::date`,
      [tokenSymbol, normalizedBucketDate],
    );

    const priorDayCheck = await client.query<{ has_prior: boolean }>(
      `SELECT EXISTS (
         SELECT 1
           FROM wallet_daily_balances
          WHERE token_symbol = $1
            AND bucket_date = ($2::date - INTERVAL '1 day')::date
          LIMIT 1
       ) AS has_prior`,
      [tokenSymbol, normalizedBucketDate],
    );
    const hasPriorDay = Boolean(priorDayCheck.rows[0]?.has_prior);

    if (hasPriorDay) {
      // Roll forward from the previous day's balances + only this bucket day's ledger events.
      await client.query(
        `INSERT INTO wallet_daily_balances (
           token_symbol,
           address,
           bucket_date,
           balance,
           balance_normalized,
           share_of_supply,
           wallet_type,
           first_seen_at,
           last_seen_at,
           created_at,
           updated_at
         )
         WITH prev_balances AS (
           SELECT
             address,
             COALESCE(balance_normalized, 0::numeric) AS balance_normalized,
             first_seen_at,
             last_seen_at
           FROM wallet_daily_balances
           WHERE token_symbol = $1
             AND bucket_date = ($2::date - INTERVAL '1 day')::date
             AND address ~ '${WALLET_ADDRESS_REGEX}'
         ),
         day_deltas AS (
           SELECT
             to_address AS address,
             COALESCE(amount_normalized, 0::numeric) AS delta,
             timestamp
           FROM transactions
           WHERE token_symbol = $1
             AND timestamp >= ($2::date)::timestamp
             AND timestamp < (($2::date + INTERVAL '1 day'))::timestamp
             AND to_address ~ '${WALLET_ADDRESS_REGEX}'
             AND (
               COALESCE(event_kind, 'transfer') = 'mint'
               OR (
                 COALESCE(event_kind, 'transfer') = 'transfer'
                 AND from_address IS DISTINCT FROM to_address
               )
             )
           UNION ALL
           SELECT
             from_address AS address,
             -COALESCE(amount_normalized, 0::numeric) AS delta,
             timestamp
           FROM transactions
           WHERE token_symbol = $1
             AND timestamp >= ($2::date)::timestamp
             AND timestamp < (($2::date + INTERVAL '1 day'))::timestamp
             AND from_address ~ '${WALLET_ADDRESS_REGEX}'
             AND (
               COALESCE(event_kind, 'transfer') IN ('burn', 'gas_fee')
               OR (
                 COALESCE(event_kind, 'transfer') = 'transfer'
                 AND from_address IS DISTINCT FROM to_address
               )
             )
         ),
         day_agg AS (
           SELECT
             address,
             SUM(delta) AS delta,
             MIN(timestamp) AS day_first_seen_at,
             MAX(timestamp) AS day_last_seen_at
           FROM day_deltas
           GROUP BY address
         ),
         balance_ledger AS (
           SELECT
             COALESCE(p.address, d.address) AS address,
             COALESCE(p.balance_normalized, 0::numeric) + COALESCE(d.delta, 0::numeric) AS balance_normalized,
             CASE
               WHEN p.first_seen_at IS NOT NULL AND d.day_first_seen_at IS NOT NULL
                 THEN LEAST(p.first_seen_at, d.day_first_seen_at)
               ELSE COALESCE(p.first_seen_at, d.day_first_seen_at)
             END AS first_seen_at,
             CASE
               WHEN p.last_seen_at IS NOT NULL AND d.day_last_seen_at IS NOT NULL
                 THEN GREATEST(p.last_seen_at, d.day_last_seen_at)
               ELSE COALESCE(p.last_seen_at, d.day_last_seen_at)
             END AS last_seen_at
           FROM prev_balances p
           FULL OUTER JOIN day_agg d
             ON d.address = p.address
         ),
         positive_ledger AS (
           SELECT
             address,
             balance_normalized,
             first_seen_at,
             last_seen_at,
             SUM(balance_normalized) OVER () AS tracked_supply
           FROM balance_ledger
           WHERE COALESCE(balance_normalized, 0::numeric) > 0::numeric
         )
         SELECT
           $1 AS token_symbol,
           pl.address,
           $2::date AS bucket_date,
           pl.balance_normalized AS balance,
           pl.balance_normalized AS balance_normalized,
           CASE
             WHEN COALESCE(NULLIF(tm.current_supply_normalized::numeric, 0::numeric), pl.tracked_supply, 0::numeric) > 0::numeric
               THEN LEAST(
                 100::numeric,
                 GREATEST(
                   0::numeric,
                   (pl.balance_normalized / COALESCE(NULLIF(tm.current_supply_normalized::numeric, 0::numeric), pl.tracked_supply)) * 100::numeric
                 )
               )
             ELSE 0::numeric
           END AS share_of_supply,
           COALESCE(n.label_type, n.label) AS wallet_type,
           pl.first_seen_at,
           pl.last_seen_at,
           NOW(),
           NOW()
         FROM positive_ledger pl
         LEFT JOIN token_metadata tm
           ON tm.token_symbol = $1
         LEFT JOIN nodes n
           ON n.token_symbol = $1
          AND n.address = pl.address
         ON CONFLICT (token_symbol, address, bucket_date) DO UPDATE
           SET balance = EXCLUDED.balance,
               balance_normalized = EXCLUDED.balance_normalized,
               share_of_supply = EXCLUDED.share_of_supply,
               wallet_type = EXCLUDED.wallet_type,
               first_seen_at = EXCLUDED.first_seen_at,
               last_seen_at = EXCLUDED.last_seen_at,
               updated_at = NOW()`,
        [tokenSymbol, normalizedBucketDate],
      );
    } else {
      await client.query(
        `INSERT INTO wallet_daily_balances (
           token_symbol,
           address,
           bucket_date,
           balance,
           balance_normalized,
           share_of_supply,
           wallet_type,
           first_seen_at,
           last_seen_at,
           created_at,
           updated_at
         )
         WITH balance_ledger AS (
           SELECT
             address,
             SUM(delta) AS balance_normalized,
             MIN(timestamp) AS first_seen_at,
             MAX(timestamp) AS last_seen_at
           FROM (
             SELECT
               to_address AS address,
               COALESCE(amount_normalized, 0::numeric) AS delta,
               timestamp
             FROM transactions
             WHERE token_symbol = $1
               AND timestamp < (($2::date + INTERVAL '1 day'))::timestamp
               AND to_address ~ '${WALLET_ADDRESS_REGEX}'
               AND (
                 COALESCE(event_kind, 'transfer') = 'mint'
                 OR (
                   COALESCE(event_kind, 'transfer') = 'transfer'
                   AND from_address IS DISTINCT FROM to_address
                 )
               )
             UNION ALL
             SELECT
               from_address AS address,
               -COALESCE(amount_normalized, 0::numeric) AS delta,
               timestamp
             FROM transactions
             WHERE token_symbol = $1
               AND timestamp < (($2::date + INTERVAL '1 day'))::timestamp
               AND from_address ~ '${WALLET_ADDRESS_REGEX}'
               AND (
                 COALESCE(event_kind, 'transfer') IN ('burn', 'gas_fee')
                 OR (
                   COALESCE(event_kind, 'transfer') = 'transfer'
                   AND from_address IS DISTINCT FROM to_address
                 )
               )
           ) deltas
           GROUP BY address
         ),
         positive_ledger AS (
           SELECT
             address,
             balance_normalized,
             first_seen_at,
             last_seen_at,
             SUM(balance_normalized) OVER () AS tracked_supply
           FROM balance_ledger
           WHERE COALESCE(balance_normalized, 0::numeric) > 0::numeric
         )
         SELECT
           $1 AS token_symbol,
           pl.address,
           $2::date AS bucket_date,
           pl.balance_normalized AS balance,
           pl.balance_normalized AS balance_normalized,
           CASE
             WHEN COALESCE(NULLIF(tm.current_supply_normalized::numeric, 0::numeric), pl.tracked_supply, 0::numeric) > 0::numeric
               THEN LEAST(
                 100::numeric,
                 GREATEST(
                   0::numeric,
                   (pl.balance_normalized / COALESCE(NULLIF(tm.current_supply_normalized::numeric, 0::numeric), pl.tracked_supply)) * 100::numeric
                 )
               )
             ELSE 0::numeric
           END AS share_of_supply,
           COALESCE(n.label_type, n.label) AS wallet_type,
           pl.first_seen_at,
           pl.last_seen_at,
           NOW(),
           NOW()
         FROM positive_ledger pl
         LEFT JOIN token_metadata tm
           ON tm.token_symbol = $1
         LEFT JOIN nodes n
           ON n.token_symbol = $1
          AND n.address = pl.address
         ON CONFLICT (token_symbol, address, bucket_date) DO UPDATE
           SET balance = EXCLUDED.balance,
               balance_normalized = EXCLUDED.balance_normalized,
               share_of_supply = EXCLUDED.share_of_supply,
               wallet_type = EXCLUDED.wallet_type,
               first_seen_at = EXCLUDED.first_seen_at,
               last_seen_at = EXCLUDED.last_seen_at,
               updated_at = NOW()`,
        [tokenSymbol, normalizedBucketDate],
      );
    }

    await client.query(
      `DELETE FROM wallet_daily_activity
        WHERE token_symbol = $1
          AND bucket_date = $2::date`,
      [tokenSymbol, normalizedBucketDate],
    );

    await client.query(
      `WITH scoped_transactions AS (
         SELECT
           token_symbol,
           from_address,
           to_address,
           COALESCE(event_kind, 'transfer') AS event_kind,
           COALESCE(amount_normalized, 0::numeric) AS amount_normalized,
           timestamp
         FROM transactions
         WHERE token_symbol = $1
           AND timestamp >= ($2::date)::timestamp
           AND timestamp < (($2::date + INTERVAL '1 day'))::timestamp
       ),
       expanded AS (
         SELECT
           token_symbol,
           to_address AS address,
           CASE
             WHEN event_kind = 'transfer'
               AND from_address IS DISTINCT FROM to_address
               AND from_address ~ '${WALLET_ADDRESS_REGEX}'
               THEN from_address
             ELSE NULL
           END AS counterparty,
           1 AS incoming_tx_count,
           0 AS outgoing_tx_count,
           amount_normalized AS incoming_volume,
           0::numeric AS outgoing_volume,
           timestamp
         FROM scoped_transactions
         WHERE event_kind IN ('transfer', 'mint')
           AND to_address ~ '${WALLET_ADDRESS_REGEX}'
         UNION ALL
         SELECT
           token_symbol,
           from_address AS address,
           CASE
             WHEN event_kind = 'transfer'
               AND to_address IS DISTINCT FROM from_address
               AND to_address ~ '${WALLET_ADDRESS_REGEX}'
               THEN to_address
             ELSE NULL
           END AS counterparty,
           0 AS incoming_tx_count,
           1 AS outgoing_tx_count,
           0::numeric AS incoming_volume,
           amount_normalized AS outgoing_volume,
           timestamp
         FROM scoped_transactions
         WHERE event_kind IN ('transfer', 'burn')
           AND from_address ~ '${WALLET_ADDRESS_REGEX}'
       )
       INSERT INTO wallet_daily_activity (
         token_symbol,
         address,
         bucket_date,
         incoming_tx_count,
         outgoing_tx_count,
         incoming_volume,
         outgoing_volume,
         net_flow,
         counterparty_count,
         last_tx_at,
         created_at,
         updated_at
       )
       SELECT
         token_symbol,
         address,
         $2::date AS bucket_date,
         SUM(incoming_tx_count)::integer,
         SUM(outgoing_tx_count)::integer,
         SUM(incoming_volume),
         SUM(outgoing_volume),
         SUM(incoming_volume) - SUM(outgoing_volume) AS net_flow,
         COUNT(DISTINCT counterparty)::integer AS counterparty_count,
         MAX(timestamp) AS last_tx_at,
         NOW(),
         NOW()
       FROM expanded
       GROUP BY token_symbol, address
       ON CONFLICT (token_symbol, address, bucket_date) DO UPDATE
         SET incoming_tx_count = EXCLUDED.incoming_tx_count,
             outgoing_tx_count = EXCLUDED.outgoing_tx_count,
             incoming_volume = EXCLUDED.incoming_volume,
             outgoing_volume = EXCLUDED.outgoing_volume,
             net_flow = EXCLUDED.net_flow,
             counterparty_count = EXCLUDED.counterparty_count,
             last_tx_at = EXCLUDED.last_tx_at,
             updated_at = NOW()`,
      [tokenSymbol, normalizedBucketDate],
    );

    await client.query(
      `INSERT INTO token_daily_metrics (
         token_symbol,
         bucket_date,
         holder_count,
         new_holder_count,
         lost_holder_count,
         active_wallet_count,
         transaction_count,
         transfer_volume,
         current_supply,
         top10_share,
         top50_share,
         top_wallet_share,
         gini_coefficient,
         median_transfer_amount,
         avg_transfer_amount,
         gas_fee_count,
         gas_fee_volume,
         created_at,
         updated_at
       )
       WITH today_balances AS (
         SELECT address, balance_normalized
         FROM wallet_daily_balances
         WHERE token_symbol = $1
           AND bucket_date = $2::date
           AND balance_normalized > 0::numeric
       ),
       prev_balances AS (
         SELECT address, balance_normalized
         FROM wallet_daily_balances
         WHERE token_symbol = $1
           AND bucket_date = ($2::date - INTERVAL '1 day')::date
           AND balance_normalized > 0::numeric
       ),
       ranked_balances AS (
         SELECT
           address,
           balance_normalized,
           ROW_NUMBER() OVER (ORDER BY balance_normalized DESC, address ASC) AS rank_desc,
           ROW_NUMBER() OVER (ORDER BY balance_normalized ASC, address ASC) AS rank_asc,
           COUNT(*) OVER () AS holder_total,
           SUM(balance_normalized) OVER () AS balance_total,
           COALESCE(
             NULLIF(
               (SELECT current_supply_normalized::numeric FROM token_metadata WHERE token_symbol = $1),
               0::numeric
             ),
             SUM(balance_normalized) OVER ()
           ) AS supply_denominator
         FROM today_balances
       ),
       scoped_transactions AS (
         SELECT amount_normalized
         FROM transactions
         WHERE token_symbol = $1
           AND timestamp >= ($2::date)::timestamp
           AND timestamp < (($2::date + INTERVAL '1 day'))::timestamp
           AND COALESCE(event_kind, 'transfer') = 'transfer'
       ),
       scoped_gas_fees AS (
         SELECT COALESCE(amount_normalized, 0::numeric) AS amount_normalized
         FROM transactions
         WHERE token_symbol = $1
           AND timestamp >= ($2::date)::timestamp
           AND timestamp < (($2::date + INTERVAL '1 day'))::timestamp
           AND COALESCE(event_kind, 'transfer') = 'gas_fee'
       )
       SELECT
         $1,
         $2::date,
         (SELECT COUNT(*) FROM today_balances),
         (
           SELECT COUNT(*)
           FROM today_balances t
           WHERE NOT EXISTS (
             SELECT 1 FROM prev_balances p WHERE p.address = t.address
           )
         ),
         (
           SELECT COUNT(*)
           FROM prev_balances p
           WHERE NOT EXISTS (
             SELECT 1 FROM today_balances t WHERE t.address = p.address
           )
         ),
         (
           SELECT COUNT(*)
           FROM wallet_daily_activity
           WHERE token_symbol = $1
             AND bucket_date = $2::date
             AND (incoming_tx_count + outgoing_tx_count) > 0
         ),
         (SELECT COUNT(*) FROM scoped_transactions),
         (SELECT COALESCE(SUM(amount_normalized), 0::numeric) FROM scoped_transactions),
         COALESCE(
           (
             SELECT current_supply_normalized::numeric
             FROM token_metadata
             WHERE token_symbol = $1
           ),
           0::numeric
         ),
         (
           SELECT COALESCE(
             CASE
               WHEN MAX(supply_denominator) > 0
                 THEN LEAST(100::numeric, GREATEST(0::numeric, (SUM(CASE WHEN rank_desc <= 10 THEN balance_normalized ELSE 0::numeric END) / MAX(supply_denominator)) * 100::numeric))
               ELSE 0::numeric
             END,
             0::numeric
           )
           FROM ranked_balances
         ),
         (
           SELECT COALESCE(
             CASE
               WHEN MAX(supply_denominator) > 0
                 THEN LEAST(100::numeric, GREATEST(0::numeric, (SUM(CASE WHEN rank_desc <= 50 THEN balance_normalized ELSE 0::numeric END) / MAX(supply_denominator)) * 100::numeric))
               ELSE 0::numeric
             END,
             0::numeric
           )
           FROM ranked_balances
         ),
         (
           SELECT COALESCE(
             CASE
               WHEN MAX(supply_denominator) > 0
                 THEN LEAST(100::numeric, GREATEST(0::numeric, (MAX(CASE WHEN rank_desc = 1 THEN balance_normalized ELSE 0::numeric END) / MAX(supply_denominator)) * 100::numeric))
               ELSE 0::numeric
             END,
             0::numeric
           )
           FROM ranked_balances
         ),
         (
           SELECT COALESCE(
             CASE
               WHEN MAX(holder_total) > 1 AND MAX(balance_total) > 0
                 THEN LEAST(
                   1::numeric,
                   GREATEST(
                     0::numeric,
                     (2::numeric * SUM(rank_asc * balance_normalized) / (MAX(holder_total) * MAX(balance_total)))
                     - ((MAX(holder_total) + 1)::numeric / MAX(holder_total))
                   )
                 )
               ELSE 0::numeric
             END,
             0::numeric
           )
           FROM ranked_balances
         ),
         (SELECT COALESCE(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount_normalized), 0::numeric) FROM scoped_transactions),
         (SELECT COALESCE(AVG(amount_normalized), 0::numeric) FROM scoped_transactions),
         (SELECT COUNT(*) FROM scoped_gas_fees),
         (SELECT COALESCE(SUM(amount_normalized), 0::numeric) FROM scoped_gas_fees),
         NOW(),
         NOW()
       ON CONFLICT (token_symbol, bucket_date) DO UPDATE
         SET holder_count = EXCLUDED.holder_count,
             new_holder_count = EXCLUDED.new_holder_count,
             lost_holder_count = EXCLUDED.lost_holder_count,
             active_wallet_count = EXCLUDED.active_wallet_count,
             transaction_count = EXCLUDED.transaction_count,
             transfer_volume = EXCLUDED.transfer_volume,
             current_supply = EXCLUDED.current_supply,
             top10_share = EXCLUDED.top10_share,
             top50_share = EXCLUDED.top50_share,
             top_wallet_share = EXCLUDED.top_wallet_share,
             gini_coefficient = EXCLUDED.gini_coefficient,
             median_transfer_amount = EXCLUDED.median_transfer_amount,
             avg_transfer_amount = EXCLUDED.avg_transfer_amount,
             gas_fee_count = EXCLUDED.gas_fee_count,
             gas_fee_volume = EXCLUDED.gas_fee_volume,
             updated_at = NOW()`,
      [tokenSymbol, normalizedBucketDate],
    );

    const migration020Check = await client.query<{ col_count: string }>(
      `SELECT COUNT(*)::text AS col_count
       FROM information_schema.columns
       WHERE table_schema = current_schema()
         AND table_name = 'token_daily_metrics'
         AND column_name IN (
           'minted_amount',
           'burned_amount',
           'net_issuance',
           'nakamoto_coefficient',
           'hhi_index'
         )`,
    );
    if (Number(migration020Check.rows[0]?.col_count ?? 0) === 5) {
      await client.query(
        `WITH day_issuance AS (
           SELECT
             COALESCE(SUM(CASE WHEN COALESCE(event_kind, 'transfer') = 'mint' THEN amount_normalized ELSE 0::numeric END), 0::numeric) AS minted_amount,
             COALESCE(SUM(CASE WHEN COALESCE(event_kind, 'transfer') = 'burn' THEN amount_normalized ELSE 0::numeric END), 0::numeric) AS burned_amount
           FROM transactions
           WHERE token_symbol = $1
             AND timestamp >= ($2::date)::timestamp
             AND timestamp < (($2::date + INTERVAL '1 day'))::timestamp
             AND COALESCE(event_kind, 'transfer') IN ('mint', 'burn')
         ),
         ranked_balances AS (
           SELECT
             balance_normalized,
             SUM(balance_normalized) OVER (ORDER BY balance_normalized DESC, address ASC) AS cum_balance,
             SUM(balance_normalized) OVER () AS total_balance,
             COALESCE(
               NULLIF(
                 (SELECT current_supply_normalized::numeric FROM token_metadata WHERE token_symbol = $1),
                 0::numeric
               ),
               SUM(balance_normalized) OVER ()
             ) AS supply_denominator
           FROM wallet_daily_balances
           WHERE token_symbol = $1
             AND bucket_date = $2::date
             AND balance_normalized > 0::numeric
         ),
         concentration AS (
           SELECT
             COALESCE(
               (
                 SELECT MIN(rn)::integer
                 FROM (
                   SELECT
                     ROW_NUMBER() OVER (ORDER BY balance_normalized DESC) AS rn,
                     cum_balance,
                     supply_denominator
                   FROM ranked_balances
                 ) s
                 WHERE supply_denominator > 0::numeric
                   AND cum_balance >= (supply_denominator * 0.5::numeric)
               ),
               0
             ) AS nakamoto_coefficient,
             COALESCE(
               (
                 SELECT ROUND(
                   SUM(
                     CASE
                       WHEN supply_denominator > 0::numeric
                         THEN POWER((balance_normalized / supply_denominator) * 100::numeric, 2)
                       ELSE 0::numeric
                     END
                   ),
                   1
                 )
                 FROM ranked_balances
               ),
               0::numeric
             ) AS hhi_index
         )
         UPDATE token_daily_metrics tdm
         SET minted_amount = d.minted_amount,
             burned_amount = d.burned_amount,
             net_issuance = d.minted_amount - d.burned_amount,
             nakamoto_coefficient = c.nakamoto_coefficient,
             hhi_index = c.hhi_index,
             updated_at = NOW()
         FROM day_issuance d, concentration c
         WHERE tdm.token_symbol = $1
           AND tdm.bucket_date = $2::date`,
        [tokenSymbol, normalizedBucketDate],
      );
    }
  });
}

export async function refreshAllTokenAnalyticsForDate(
  bucketDate = new Date(),
): Promise<number> {
  const tokenSymbols = await getAvailableTokens();

  for (const tokenSymbol of tokenSymbols) {
    await refreshTokenAnalyticsForDate(tokenSymbol, bucketDate);
  }

  return tokenSymbols.length;
}

export async function getTokenDailyMetrics(
  tokenSymbol: string,
  days: number,
): Promise<TokenDailyMetricsRecord[]> {
  const safeDays = Math.max(1, Math.min(3650, Math.floor(days || 30)));
  const result = await databasePool.query(
    `SELECT
       token_symbol,
       bucket_date::text AS bucket_date,
       holder_count,
       new_holder_count,
       lost_holder_count,
       active_wallet_count,
       transaction_count,
       transfer_volume,
       current_supply,
       top10_share,
       top50_share,
       top_wallet_share,
       gini_coefficient,
       median_transfer_amount,
       avg_transfer_amount,
       gas_fee_count,
       gas_fee_volume,
       updated_at
     FROM token_daily_metrics
     WHERE token_symbol = $1
     ORDER BY bucket_date DESC
     LIMIT $2`,
    [tokenSymbol, safeDays],
  );

  return result.rows.reverse().map(mapTokenDailyMetricsRow);
}

export async function getTokenTopMovers(
  tokenSymbol: string,
  windowDays: number,
  limit: number,
): Promise<TokenTopMoverRecord[]> {
  const safeWindowDays = Math.max(
    1,
    Math.min(365, Math.floor(windowDays || 7)),
  );
  const safeLimit = Math.max(1, Math.min(200, Math.floor(limit || 20)));
  const result = await databasePool.query(
    `WITH latest_window AS (
       SELECT MAX(timestamp) AS latest_ts
       FROM transactions
       WHERE token_symbol = $1
     ),
     window_bounds AS (
       SELECT
         latest_ts,
         latest_ts - ($2::text || ' days')::interval AS baseline_ts
       FROM latest_window
       WHERE latest_ts IS NOT NULL
     ),
     scoped_transactions AS (
       SELECT
         t.from_address,
         t.to_address,
         COALESCE(t.event_kind, 'transfer') AS event_kind,
         COALESCE(t.amount_normalized, 0::numeric) AS amount_normalized
       FROM transactions t
       CROSS JOIN window_bounds wb
       WHERE t.token_symbol = $1
         AND t.timestamp > wb.baseline_ts
         AND t.timestamp <= wb.latest_ts
     ),
     window_deltas AS (
       SELECT
         address,
         SUM(delta) AS raw_delta
       FROM (
         SELECT
           to_address AS address,
           amount_normalized AS delta
         FROM scoped_transactions
         WHERE to_address ~ '${WALLET_ADDRESS_REGEX}'
           AND (
             event_kind = 'mint'
             OR (event_kind = 'transfer' AND from_address IS DISTINCT FROM to_address)
           )
         UNION ALL
         SELECT
           from_address AS address,
           -amount_normalized AS delta
         FROM scoped_transactions
         WHERE from_address ~ '${WALLET_ADDRESS_REGEX}'
           AND (
             event_kind IN ('burn', 'gas_fee')
             OR (event_kind = 'transfer' AND from_address IS DISTINCT FROM to_address)
           )
       ) deltas
       GROUP BY address
       HAVING SUM(delta) <> 0::numeric
     ),
     reconciled AS (
       SELECT
         w.address,
         n.label,
         n.label_type,
         n.label_source,
         n.label_confidence,
         wb.latest_ts,
         wb.baseline_ts,
         GREATEST(
           0::numeric,
           COALESCE(
             n.balance_normalized,
             CASE WHEN w.raw_delta > 0::numeric THEN w.raw_delta ELSE 0::numeric END
           )
         ) AS latest_balance,
         CASE
           WHEN n.balance_normalized IS NOT NULL
             AND w.raw_delta > GREATEST(0::numeric, n.balance_normalized)
             THEN GREATEST(0::numeric, n.balance_normalized)
           ELSE w.raw_delta
         END AS delta_balance
       FROM window_deltas w
       CROSS JOIN window_bounds wb
       LEFT JOIN nodes n
         ON n.token_symbol = $1
        AND n.address = w.address
     ),
     with_baseline AS (
       SELECT
         address,
         label,
         label_type,
         label_source,
         label_confidence,
         (latest_ts AT TIME ZONE 'UTC')::date::text AS latest_date,
         (baseline_ts AT TIME ZONE 'UTC')::date::text AS baseline_date,
         latest_balance,
         GREATEST(0::numeric, latest_balance - delta_balance) AS baseline_balance,
         delta_balance
       FROM reconciled
       WHERE delta_balance <> 0::numeric
     )
     SELECT
       $1 AS token_symbol,
       address,
       label,
       label_type,
       label_source,
       label_confidence,
       latest_date,
       baseline_date,
       latest_balance,
       baseline_balance,
       delta_balance,
       CASE
         WHEN baseline_balance > 0::numeric
           THEN (delta_balance / baseline_balance) * 100::numeric
         ELSE NULL
       END AS delta_pct
     FROM with_baseline
     WHERE latest_balance > 0::numeric
        OR baseline_balance > 0::numeric
     ORDER BY ABS(delta_balance) DESC,
              address ASC
     LIMIT $3`,
    [tokenSymbol, safeWindowDays, safeLimit],
  );

  return result.rows.map(mapTokenTopMoverRow);
}

const HOLDER_BAND_DEFS: Array<{
  band: TokenHolderBandKey;
  label: string;
  rangeLabel: string;
  minPct: number;
  maxPct: number | null;
}> = [
  { band: "shrimp", label: "Shrimp", rangeLabel: "< 0.01%", minPct: 0, maxPct: 0.01 },
  { band: "fish", label: "Fish", rangeLabel: "0.01% – 0.1%", minPct: 0.01, maxPct: 0.1 },
  { band: "dolphin", label: "Dolphin", rangeLabel: "0.1% – 1%", minPct: 0.1, maxPct: 1 },
  { band: "shark", label: "Shark", rangeLabel: "1% – 5%", minPct: 1, maxPct: 5 },
  { band: "whale", label: "Whale", rangeLabel: "≥ 5%", minPct: 5, maxPct: null },
];

const DORMANCY_BAND_DEFS: Array<{
  band: TokenDormancyBandKey;
  label: string;
}> = [
  { band: "active_30d", label: "Active (<30d)" },
  { band: "dormant_30_90d", label: "30–90d" },
  { band: "dormant_90_180d", label: "90–180d" },
  { band: "dormant_180_365d", label: "180–365d" },
  { band: "dormant_365d_plus", label: "365d+ / No Tx" },
];

export function buildTrailingDateSeries(
  days: number,
  referenceDate = new Date(),
): string[] {
  const safeDays = Math.max(1, Math.min(365, Math.floor(days || 30)));
  const endUtc = Date.UTC(
    referenceDate.getUTCFullYear(),
    referenceDate.getUTCMonth(),
    referenceDate.getUTCDate(),
  );
  const dates: string[] = [];
  for (let offset = safeDays - 1; offset >= 0; offset -= 1) {
    dates.push(normalizeBucketDate(new Date(endUtc - offset * 86_400_000)));
  }
  return dates;
}

export function computeConcentrationMetrics(
  balances: number[],
  supplyBase?: number,
): {
  trackedSupply: number;
  nakamotoCoefficient: number | null;
  nakamotoTrackedCoefficient: number;
  supplyBasis: "current_supply" | "tracked_supply";
  hhiIndex: number;
  hhiTier: "low" | "moderate" | "high";
  giniCoefficient: number;
  top10Share: number;
  top50Share: number;
  topWalletShare: number;
} {
  const cleanBalances = (Array.isArray(balances) ? balances : [])
    .map((value) => Number(value))
    .filter((value) => Number.isFinite(value) && value > 0)
    .sort((a, b) => b - a);

  const trackedSupply = cleanBalances.reduce((acc, value) => acc + value, 0);
  const parsedSupplyBase = Number(supplyBase);
  const hasSupplyBase =
    Number.isFinite(parsedSupplyBase) && parsedSupplyBase > 0;
  const supplyBasis: "current_supply" | "tracked_supply" = hasSupplyBase
    ? "current_supply"
    : "tracked_supply";
  const denominator = hasSupplyBase ? parsedSupplyBase : trackedSupply;

  if (cleanBalances.length === 0 || trackedSupply <= 0 || denominator <= 0) {
    return {
      trackedSupply: 0,
      nakamotoCoefficient: null,
      nakamotoTrackedCoefficient: 0,
      supplyBasis,
      hhiIndex: 0,
      hhiTier: "low",
      giniCoefficient: 0,
      top10Share: 0,
      top50Share: 0,
      topWalletShare: 0,
    };
  }

  let cumulative = 0;
  let nakamotoCoefficient: number | null = null;
  const target50 = denominator * 0.5;
  for (let i = 0; i < cleanBalances.length; i += 1) {
    cumulative += cleanBalances[i];
    if (cumulative >= target50) {
      nakamotoCoefficient = i + 1;
      break;
    }
  }

  let cumulativeTracked = 0;
  let nakamotoTrackedCoefficient = 0;
  const target50Tracked = trackedSupply * 0.5;
  for (let i = 0; i < cleanBalances.length; i += 1) {
    cumulativeTracked += cleanBalances[i];
    if (cumulativeTracked >= target50Tracked) {
      nakamotoTrackedCoefficient = i + 1;
      break;
    }
  }

  let hhiRaw = 0;
  for (const balance of cleanBalances) {
    const sharePct = (balance / denominator) * 100;
    hhiRaw += sharePct * sharePct;
  }
  const hhiIndex = Math.round(hhiRaw * 10) / 10;
  const hhiTier: "low" | "moderate" | "high" =
    hhiIndex < 1500 ? "low" : hhiIndex < 2500 ? "moderate" : "high";

  // Lorenz-curve Gini mathematically requires the sum of the observed balances (trackedSupply)
  // rather than total currentSupply so the coefficient stays properly bounded in [0, 1].
  const ascending = [...cleanBalances].reverse();
  const n = ascending.length;
  let giniCoefficient = 0;
  if (n > 1) {
    let weightedSum = 0;
    for (let i = 0; i < n; i += 1) {
      weightedSum += (i + 1) * ascending[i];
    }
    const rawGini = (2 * weightedSum) / (n * trackedSupply) - (n + 1) / n;
    giniCoefficient = Math.min(1, Math.max(0, Math.round(rawGini * 10000) / 10000));
  }

  const topWalletShare = Math.min(
    100,
    Math.round(((cleanBalances[0] / denominator) * 100) * 100) / 100,
  );
  const top10Share = Math.min(
    100,
    Math.round(
      ((cleanBalances.slice(0, 10).reduce((s, v) => s + v, 0) / denominator) *
        100) *
        100,
    ) / 100,
  );
  const top50Share = Math.min(
    100,
    Math.round(
      ((cleanBalances.slice(0, 50).reduce((s, v) => s + v, 0) / denominator) *
        100) *
        100,
    ) / 100,
  );

  return {
    trackedSupply,
    nakamotoCoefficient,
    nakamotoTrackedCoefficient,
    supplyBasis,
    hhiIndex,
    hhiTier,
    giniCoefficient,
    top10Share,
    top50Share,
    topWalletShare,
  };
}

export function computeHolderBands(
  balances: number[],
  supplyBase?: number,
): TokenHolderBandRecord[] {
  const cleanBalances = (Array.isArray(balances) ? balances : [])
    .map((value) => Number(value))
    .filter((value) => Number.isFinite(value) && value > 0);
  const trackedSupply = cleanBalances.reduce((acc, value) => acc + value, 0);
  const denominator =
    Number.isFinite(Number(supplyBase)) && Number(supplyBase) > 0
      ? Number(supplyBase)
      : trackedSupply;

  const accumulators = HOLDER_BAND_DEFS.map((def) => ({
    band: def.band,
    label: def.label,
    rangeLabel: def.rangeLabel,
    holderCount: 0,
    totalBalance: 0,
    supplySharePct: 0,
  }));

  if (denominator <= 0) {
    return accumulators;
  }

  for (const balance of cleanBalances) {
    const pct = (balance / denominator) * 100;
    const bandIndex = HOLDER_BAND_DEFS.findIndex(
      (def) => pct >= def.minPct && (def.maxPct === null || pct < def.maxPct),
    );
    const target = accumulators[bandIndex >= 0 ? bandIndex : 0];
    target.holderCount += 1;
    target.totalBalance += balance;
  }

  const shareDenominator = trackedSupply > 0 ? trackedSupply : denominator;
  for (const entry of accumulators) {
    entry.supplySharePct =
      shareDenominator > 0
        ? Math.min(
            100,
            Math.round(((entry.totalBalance / shareDenominator) * 100) * 100) /
              100,
          )
        : 0;
  }

  return accumulators;
}

export function classifyFlowCategory({
  fromAddress,
  toAddress,
  poolSet,
  exchangeSet,
}: {
  fromAddress: string;
  toAddress: string;
  poolSet: Set<string>;
  exchangeSet: Set<string>;
}): TokenWhaleTransferCategory {
  const fromIsPool = poolSet.has(fromAddress);
  const toIsPool = poolSet.has(toAddress);
  if (fromIsPool && !toIsPool) return "dex_buy";
  if (toIsPool && !fromIsPool) return "dex_sell";

  const fromIsEx = exchangeSet.has(fromAddress);
  const toIsEx = exchangeSet.has(toAddress);
  if (toIsEx && !fromIsEx) return "exchange_inflow";
  if (fromIsEx && !toIsEx) return "exchange_outflow";

  return "whale_transfer";
}

export async function getTokenHealthAnalytics(
  tokenSymbol: string,
  days = 30,
  queryImpl: SqlQueryFn = databasePool.query.bind(databasePool),
): Promise<TokenHealthAnalyticsRecord> {
  const safeDays = Math.max(1, Math.min(365, Math.floor(days || 30)));
  const dateSeries = buildTrailingDateSeries(safeDays);

  const [metaResult, holdersResult, issuanceResult, dormancyResult, metricsResult] =
    await Promise.all([
      queryImpl(
        `SELECT
           current_supply_normalized
         FROM token_metadata
         WHERE token_symbol = $1
         LIMIT 1`,
        [tokenSymbol],
      ),
      queryImpl(
        `SELECT
           COALESCE(balance_normalized, 0::numeric) AS balance_normalized
         FROM nodes
         WHERE token_symbol = $1
           AND address <> '${NULL_BURN_ADDRESS}'
           AND address ~ '${WALLET_ADDRESS_REGEX}'
           AND COALESCE(balance_normalized, 0::numeric) > 0::numeric`,
        [tokenSymbol],
      ),
      queryImpl(
        `SELECT
           TO_CHAR(timestamp::date, 'YYYY-MM-DD') AS bucket_date,
           COALESCE(SUM(CASE WHEN event_kind = 'mint' THEN amount_normalized ELSE 0::numeric END), 0::numeric) AS minted_amount,
           COALESCE(SUM(CASE WHEN event_kind = 'burn' THEN amount_normalized ELSE 0::numeric END), 0::numeric) AS burned_amount,
           COUNT(*) FILTER (WHERE event_kind = 'mint')::integer AS mint_count,
           COUNT(*) FILTER (WHERE event_kind = 'burn')::integer AS burn_count
         FROM transactions
         WHERE token_symbol = $1
           AND event_kind IN ('mint', 'burn')
           AND timestamp >= ((NOW() AT TIME ZONE 'UTC')::date - ($2::integer - 1) * INTERVAL '1 day')
         GROUP BY 1
         ORDER BY 1 ASC`,
        [tokenSymbol, safeDays],
      ),
      queryImpl(
        `WITH holder_activity AS (
           SELECT
             n.address,
             COALESCE(n.balance_normalized, 0::numeric) AS balance_normalized,
             (
               SELECT MAX(w.last_tx_at)
               FROM wallet_daily_activity w
               WHERE w.token_symbol = $1
                 AND w.address = n.address
             ) AS last_tx_at
           FROM nodes n
           WHERE n.token_symbol = $1
             AND n.address <> '${NULL_BURN_ADDRESS}'
             AND n.address ~ '${WALLET_ADDRESS_REGEX}'
             AND COALESCE(n.balance_normalized, 0::numeric) > 0::numeric
         )
         SELECT
           CASE
             WHEN last_tx_at >= (NOW() AT TIME ZONE 'UTC' - INTERVAL '30 days') THEN 'active_30d'
             WHEN last_tx_at >= (NOW() AT TIME ZONE 'UTC' - INTERVAL '90 days') THEN 'dormant_30_90d'
             WHEN last_tx_at >= (NOW() AT TIME ZONE 'UTC' - INTERVAL '180 days') THEN 'dormant_90_180d'
             WHEN last_tx_at >= (NOW() AT TIME ZONE 'UTC' - INTERVAL '365 days') THEN 'dormant_180_365d'
             ELSE 'dormant_365d_plus'
           END AS band,
           COUNT(*)::integer AS holder_count,
           COALESCE(SUM(balance_normalized), 0::numeric) AS total_balance
         FROM holder_activity
         GROUP BY 1`,
        [tokenSymbol],
      ),
      queryImpl(
        `SELECT
           bucket_date::text AS bucket_date,
           COALESCE(transfer_volume, 0::numeric) AS transfer_volume,
           COALESCE(current_supply, 0::numeric) AS current_supply,
           COALESCE(transaction_count, 0)::integer AS transaction_count
         FROM token_daily_metrics
         WHERE token_symbol = $1
           AND bucket_date >= ((NOW() AT TIME ZONE 'UTC')::date - ($2::integer - 1) * INTERVAL '1 day')::date
         ORDER BY bucket_date ASC`,
        [tokenSymbol, safeDays],
      ),
    ]);

  const metaRow = metaResult.rows[0];
  const balances = holdersResult.rows.map((row) =>
    Number(row.balance_normalized ?? 0),
  );
  const metadataSupply = Number(metaRow?.current_supply_normalized ?? 0);
  const hasMetadataSupply =
    Number.isFinite(metadataSupply) && metadataSupply > 0;
  const concentration = computeConcentrationMetrics(
    balances,
    hasMetadataSupply ? metadataSupply : undefined,
  );
  const currentSupply = hasMetadataSupply
    ? metadataSupply
    : concentration.trackedSupply;
  const untrackedSupply = Math.max(0, currentSupply - concentration.trackedSupply);
  const supplyCoveragePct =
    currentSupply > 0
      ? Math.min(
          100,
          Math.max(
            0,
            Math.round(((concentration.trackedSupply / currentSupply) * 100) * 100) /
              100,
          ),
        )
      : 0;
  const supplyDenominator =
    currentSupply > 0 ? currentSupply : concentration.trackedSupply;
  const holderCount = balances.length;

  const holderBands = computeHolderBands(balances, supplyDenominator);

  const issuanceByDate = new Map<string, TokenIssuanceDayRecord>();
  for (const row of issuanceResult.rows) {
    const bucketDate = String(row.bucket_date || "").slice(0, 10);
    const mintedAmount = Math.max(0, Number(row.minted_amount ?? 0));
    const burnedAmount = Math.max(0, Number(row.burned_amount ?? 0));
    issuanceByDate.set(bucketDate, {
      bucketDate,
      mintedAmount,
      burnedAmount,
      netIssuance: mintedAmount - burnedAmount,
      mintCount: Math.max(0, Number(row.mint_count ?? 0)),
      burnCount: Math.max(0, Number(row.burn_count ?? 0)),
    });
  }

  let totalMinted = 0;
  let totalBurned = 0;
  const dailyIssuance: TokenIssuanceDayRecord[] = dateSeries.map((bucketDate) => {
    const existing = issuanceByDate.get(bucketDate);
    if (existing) {
      totalMinted += existing.mintedAmount;
      totalBurned += existing.burnedAmount;
      return existing;
    }
    return {
      bucketDate,
      mintedAmount: 0,
      burnedAmount: 0,
      netIssuance: 0,
      mintCount: 0,
      burnCount: 0,
    };
  });

  const dormancyByBand = new Map<
    TokenDormancyBandKey,
    { holderCount: number; totalBalance: number }
  >();
  let totalDormancyBalance = 0;
  for (const row of dormancyResult.rows) {
    const band = String(row.band || "dormant_365d_plus") as TokenDormancyBandKey;
    const balance = Math.max(0, Number(row.total_balance ?? 0));
    const count = Math.max(0, Number(row.holder_count ?? 0));
    totalDormancyBalance += balance;
    dormancyByBand.set(band, { holderCount: count, totalBalance: balance });
  }
  const dormancyDenominator =
    totalDormancyBalance > 0 ? totalDormancyBalance : supplyDenominator;

  const dormancyBands: TokenDormancyBandRecord[] = DORMANCY_BAND_DEFS.map(
    (def) => {
      const entry = dormancyByBand.get(def.band);
      const totalBalance = entry?.totalBalance ?? 0;
      const supplySharePct =
        dormancyDenominator > 0
          ? Math.min(
              100,
              Math.round(((totalBalance / dormancyDenominator) * 100) * 100) /
                100,
            )
          : 0;
      return {
        band: def.band,
        label: def.label,
        holderCount: entry?.holderCount ?? 0,
        totalBalance,
        supplySharePct,
      };
    },
  );
  const activeSupplyPct = dormancyBands[0]?.supplySharePct ?? 0;
  const dormant90dPlusPct =
    Math.round(
      dormancyBands
        .slice(2)
        .reduce((acc, band) => acc + band.supplySharePct, 0) * 100,
    ) / 100;

  const metricsByDate = new Map<
    string,
    { transferVolume: number; supply: number; transactionCount: number }
  >();
  for (const row of metricsResult.rows) {
    const bucketDate = String(row.bucket_date || "").slice(0, 10);
    metricsByDate.set(bucketDate, {
      transferVolume: Math.max(0, Number(row.transfer_volume ?? 0)),
      supply: Math.max(0, Number(row.current_supply ?? 0)),
      transactionCount: Math.max(0, Number(row.transaction_count ?? 0)),
    });
  }

  let periodVolume = 0;
  let velocityPctSum = 0;
  const dailyVelocity: TokenVelocityDayRecord[] = dateSeries.map((bucketDate) => {
    const row = metricsByDate.get(bucketDate);
    const transferVolume = row?.transferVolume ?? 0;
    const supply =
      row && row.supply > 0 ? row.supply : supplyDenominator;
    const velocityPct =
      supply > 0
        ? Math.round(((transferVolume / supply) * 100) * 1000) / 1000
        : 0;
    periodVolume += transferVolume;
    velocityPctSum += velocityPct;
    return {
      bucketDate,
      transferVolume,
      supply,
      velocityPct,
      transactionCount: row?.transactionCount ?? 0,
    };
  });

  const periodTurnoverPct =
    supplyDenominator > 0
      ? Math.round(((periodVolume / supplyDenominator) * 100) * 100) / 100
      : 0;
  const annualizedVelocity =
    supplyDenominator > 0
      ? Math.round(
          ((periodVolume / supplyDenominator) * (365 / safeDays)) * 1000,
        ) / 1000
      : 0;
  const avgDailyVelocityPct =
    Math.round((velocityPctSum / safeDays) * 1000) / 1000;

  return {
    tokenSymbol,
    days: safeDays,
    trackedSupply: concentration.trackedSupply,
    currentSupply,
    untrackedSupply,
    supplyCoveragePct,
    holderCount,
    concentration: {
      nakamotoCoefficient: concentration.nakamotoCoefficient,
      nakamotoTrackedCoefficient: concentration.nakamotoTrackedCoefficient,
      supplyBasis: concentration.supplyBasis,
      hhiIndex: concentration.hhiIndex,
      hhiTier: concentration.hhiTier,
      giniCoefficient: concentration.giniCoefficient,
      top10Share: concentration.top10Share,
      top50Share: concentration.top50Share,
      topWalletShare: concentration.topWalletShare,
    },
    issuance: {
      totalMinted,
      totalBurned,
      netIssuance: totalMinted - totalBurned,
      daily: dailyIssuance,
    },
    holderBands,
    dormancy: {
      activeSupplyPct,
      dormant90dPlusPct: Math.min(100, dormant90dPlusPct),
      bands: dormancyBands,
    },
    velocity: {
      periodVolume,
      periodTurnoverPct,
      annualizedVelocity,
      avgDailyVelocityPct,
      daily: dailyVelocity,
    },
    computedAt: new Date().toISOString(),
  };
}

export async function getTokenFlowAnalytics(
  tokenSymbol: string,
  days = 30,
  options: {
    poolAddresses?: string[];
    limit?: number;
    queryImpl?: SqlQueryFn;
  } = {},
): Promise<TokenFlowAnalyticsRecord> {
  const safeDays = Math.max(1, Math.min(365, Math.floor(days || 30)));
  const safeLimit = Math.max(5, Math.min(100, Math.floor(options.limit || 30)));
  const queryImpl =
    options.queryImpl ?? databasePool.query.bind(databasePool);
  const poolAddresses =
    options.poolAddresses && options.poolAddresses.length > 0
      ? options.poolAddresses
      : parseSaturnPoolAddresses(process.env.SATURN_POOL_ADDRESSES);
  const poolSet = new Set(poolAddresses);
  const dateSeries = buildTrailingDateSeries(safeDays);

  const [supplyResult, entitiesResult] = await Promise.all([
    queryImpl(
      `SELECT
         COALESCE(
           (SELECT NULLIF(current_supply_normalized::numeric, 0::numeric)
            FROM token_metadata
            WHERE token_symbol = $1
            LIMIT 1),
           (SELECT COALESCE(SUM(balance_normalized), 0::numeric)
            FROM nodes
            WHERE token_symbol = $1
              AND address <> '${NULL_BURN_ADDRESS}'
              AND COALESCE(balance_normalized, 0::numeric) > 0::numeric),
           0::numeric
         ) AS tracked_supply`,
      [tokenSymbol],
    ),
    queryImpl(
      `SELECT
         address,
         label,
         label_type,
         COALESCE(balance_normalized, 0::numeric) AS balance_normalized
       FROM nodes
       WHERE token_symbol = $1
         AND address <> '${NULL_BURN_ADDRESS}'
         AND (
           address = ANY($2::text[])
           OR LOWER(COALESCE(label_type, '')) IN ('exchange', 'treasury', 'hub', 'known_registry')
           OR COALESCE(label, '') ~* '(kucoin|gate\\.?io|mexc|binance|coinex|bitget|okx|htx|huobi|exchange|treasury)'
         )`,
      [tokenSymbol, poolAddresses],
    ),
  ]);

  const trackedSupply = Math.max(
    0,
    Number(supplyResult.rows[0]?.tracked_supply ?? 0),
  );
  const whaleThresholdAmount =
    trackedSupply > 0 ? trackedSupply * (WHALE_THRESHOLD_PCT / 100) : 0;

  const entityMetaMap = new Map<
    string,
    {
      address: string;
      label: string;
      labelType: string | null;
      category: "dex_pool" | "exchange";
      currentBalance: number;
    }
  >();

  for (const poolAddr of poolAddresses) {
    entityMetaMap.set(poolAddr, {
      address: poolAddr,
      label: `Saturn Pool ${poolAddr.slice(0, 6)}...${poolAddr.slice(-4)}`,
      labelType: "dex_pool",
      category: "dex_pool",
      currentBalance: 0,
    });
  }

  const exchangeAddresses: string[] = [];
  for (const row of entitiesResult.rows) {
    const address = String(row.address || "").trim();
    if (!address) continue;
    const isPool = poolSet.has(address);
    const label = row.label
      ? String(row.label)
      : isPool
        ? `Saturn Pool ${address.slice(0, 6)}...${address.slice(-4)}`
        : `${address.slice(0, 6)}...${address.slice(-4)}`;
    const labelType = row.label_type ? String(row.label_type) : null;
    const currentBalance = Math.max(0, Number(row.balance_normalized ?? 0));

    if (isPool) {
      entityMetaMap.set(address, {
        address,
        label,
        labelType: labelType ?? "dex_pool",
        category: "dex_pool",
        currentBalance,
      });
    } else {
      exchangeAddresses.push(address);
      entityMetaMap.set(address, {
        address,
        label,
        labelType,
        category: "exchange",
        currentBalance,
      });
    }
  }
  const exchangeSet = new Set(exchangeAddresses);

  const dexDailyPromise =
    poolAddresses.length > 0
      ? queryImpl(
          `SELECT
             TO_CHAR(timestamp::date, 'YYYY-MM-DD') AS bucket_date,
             COALESCE(SUM(CASE WHEN from_address = ANY($3::text[]) THEN amount_normalized ELSE 0::numeric END), 0::numeric) AS buy_volume,
             COALESCE(SUM(CASE WHEN to_address = ANY($3::text[]) THEN amount_normalized ELSE 0::numeric END), 0::numeric) AS sell_volume,
             COUNT(*) FILTER (WHERE from_address = ANY($3::text[]))::integer AS buy_count,
             COUNT(*) FILTER (WHERE to_address = ANY($3::text[]))::integer AS sell_count,
             COUNT(DISTINCT CASE
               WHEN from_address = ANY($3::text[]) THEN to_address
               ELSE from_address
             END)::integer AS unique_swappers
           FROM transactions
           WHERE token_symbol = $1
             AND COALESCE(event_kind, 'transfer') = 'transfer'
             AND timestamp >= ((NOW() AT TIME ZONE 'UTC')::date - ($2::integer - 1) * INTERVAL '1 day')
             AND (
               (from_address = ANY($3::text[]) AND to_address LIKE 'P2K%')
               OR (to_address = ANY($3::text[]) AND from_address LIKE 'P2K%')
             )
           GROUP BY 1
           ORDER BY 1 ASC`,
          [tokenSymbol, safeDays, poolAddresses],
        )
      : Promise.resolve({ rows: [] });

  const dexOverallPromise =
    poolAddresses.length > 0
      ? queryImpl(
          `SELECT
             COUNT(DISTINCT CASE
               WHEN from_address = ANY($3::text[]) THEN to_address
               ELSE from_address
             END)::integer AS unique_swappers
           FROM transactions
           WHERE token_symbol = $1
             AND COALESCE(event_kind, 'transfer') = 'transfer'
             AND timestamp >= ((NOW() AT TIME ZONE 'UTC')::date - ($2::integer - 1) * INTERVAL '1 day')
             AND (
               (from_address = ANY($3::text[]) AND to_address LIKE 'P2K%')
               OR (to_address = ANY($3::text[]) AND from_address LIKE 'P2K%')
             )`,
          [tokenSymbol, safeDays, poolAddresses],
        )
      : Promise.resolve({ rows: [] });

  const dexEntitiesPromise =
    poolAddresses.length > 0
      ? queryImpl(
          `SELECT
             CASE WHEN from_address = ANY($3::text[]) THEN from_address ELSE to_address END AS entity_address,
             COALESCE(SUM(CASE WHEN to_address = ANY($3::text[]) THEN amount_normalized ELSE 0::numeric END), 0::numeric) AS inflow_volume,
             COALESCE(SUM(CASE WHEN from_address = ANY($3::text[]) THEN amount_normalized ELSE 0::numeric END), 0::numeric) AS outflow_volume,
             COUNT(*)::integer AS tx_count
           FROM transactions
           WHERE token_symbol = $1
             AND COALESCE(event_kind, 'transfer') = 'transfer'
             AND timestamp >= ((NOW() AT TIME ZONE 'UTC')::date - ($2::integer - 1) * INTERVAL '1 day')
             AND (
               (from_address = ANY($3::text[]) AND to_address LIKE 'P2K%')
               OR (to_address = ANY($3::text[]) AND from_address LIKE 'P2K%')
             )
           GROUP BY 1`,
          [tokenSymbol, safeDays, poolAddresses],
        )
      : Promise.resolve({ rows: [] });

  const exchangeDailyPromise =
    exchangeAddresses.length > 0
      ? queryImpl(
          `SELECT
             TO_CHAR(timestamp::date, 'YYYY-MM-DD') AS bucket_date,
             COALESCE(SUM(CASE WHEN to_address = ANY($3::text[]) THEN amount_normalized ELSE 0::numeric END), 0::numeric) AS inflow_volume,
             COALESCE(SUM(CASE WHEN from_address = ANY($3::text[]) THEN amount_normalized ELSE 0::numeric END), 0::numeric) AS outflow_volume,
             COUNT(*) FILTER (WHERE to_address = ANY($3::text[]))::integer AS inflow_count,
             COUNT(*) FILTER (WHERE from_address = ANY($3::text[]))::integer AS outflow_count
           FROM transactions
           WHERE token_symbol = $1
             AND COALESCE(event_kind, 'transfer') = 'transfer'
             AND timestamp >= ((NOW() AT TIME ZONE 'UTC')::date - ($2::integer - 1) * INTERVAL '1 day')
             AND (
               (to_address = ANY($3::text[]) AND NOT (from_address = ANY($3::text[])))
               OR (from_address = ANY($3::text[]) AND NOT (to_address = ANY($3::text[])))
             )
           GROUP BY 1
           ORDER BY 1 ASC`,
          [tokenSymbol, safeDays, exchangeAddresses],
        )
      : Promise.resolve({ rows: [] });

  const exchangeEntitiesPromise =
    exchangeAddresses.length > 0
      ? queryImpl(
          `SELECT
             CASE WHEN to_address = ANY($3::text[]) THEN to_address ELSE from_address END AS entity_address,
             COALESCE(SUM(CASE WHEN to_address = ANY($3::text[]) THEN amount_normalized ELSE 0::numeric END), 0::numeric) AS inflow_volume,
             COALESCE(SUM(CASE WHEN from_address = ANY($3::text[]) THEN amount_normalized ELSE 0::numeric END), 0::numeric) AS outflow_volume,
             COUNT(*)::integer AS tx_count
           FROM transactions
           WHERE token_symbol = $1
             AND COALESCE(event_kind, 'transfer') = 'transfer'
             AND timestamp >= ((NOW() AT TIME ZONE 'UTC')::date - ($2::integer - 1) * INTERVAL '1 day')
             AND (
               (to_address = ANY($3::text[]) AND NOT (from_address = ANY($3::text[])))
               OR (from_address = ANY($3::text[]) AND NOT (to_address = ANY($3::text[])))
             )
           GROUP BY 1`,
          [tokenSymbol, safeDays, exchangeAddresses],
        )
      : Promise.resolve({ rows: [] });

  const whaleFeedPromise = queryImpl(
    `SELECT
       t.tx_hash,
       t.event_index,
       t.timestamp,
       t.from_address,
       fn.label AS from_label,
       fn.label_type AS from_label_type,
       t.to_address,
       tn.label AS to_label,
       tn.label_type AS to_label_type,
       COALESCE(t.amount_normalized, 0::numeric) AS amount_normalized
     FROM transactions t
     LEFT JOIN nodes fn
       ON fn.token_symbol = t.token_symbol
      AND fn.address = t.from_address
     LEFT JOIN nodes tn
       ON tn.token_symbol = t.token_symbol
      AND tn.address = t.to_address
     WHERE t.token_symbol = $1
       AND COALESCE(t.event_kind, 'transfer') = 'transfer'
       AND t.from_address IS DISTINCT FROM t.to_address
       AND t.from_address ~ '${WALLET_ADDRESS_REGEX}'
       AND t.to_address ~ '${WALLET_ADDRESS_REGEX}'
       AND t.timestamp >= ((NOW() AT TIME ZONE 'UTC')::date - ($2::integer - 1) * INTERVAL '1 day')
       AND COALESCE(t.amount_normalized, 0::numeric) >= $3::numeric
     ORDER BY t.timestamp DESC, t.amount_normalized DESC
     LIMIT $4`,
    [tokenSymbol, safeDays, whaleThresholdAmount, safeLimit],
  );

  const [
    dexDailyRes,
    dexOverallRes,
    dexEntitiesRes,
    exchangeDailyRes,
    exchangeEntitiesRes,
    whaleFeedResInitial,
  ] = await Promise.all([
    dexDailyPromise,
    dexOverallPromise,
    dexEntitiesPromise,
    exchangeDailyPromise,
    exchangeEntitiesPromise,
    whaleFeedPromise,
  ]);

  let whaleRows = whaleFeedResInitial.rows;
  if (
    whaleRows.length < FALLBACK_WHALE_FEED_MIN_ROWS &&
    whaleThresholdAmount > 0
  ) {
    const fallbackRes = await queryImpl(
      `SELECT
         t.tx_hash,
         t.event_index,
         t.timestamp,
         t.from_address,
         fn.label AS from_label,
         fn.label_type AS from_label_type,
         t.to_address,
         tn.label AS to_label,
         tn.label_type AS to_label_type,
         COALESCE(t.amount_normalized, 0::numeric) AS amount_normalized
       FROM transactions t
       LEFT JOIN nodes fn
         ON fn.token_symbol = t.token_symbol
        AND fn.address = t.from_address
       LEFT JOIN nodes tn
         ON tn.token_symbol = t.token_symbol
        AND tn.address = t.to_address
       WHERE t.token_symbol = $1
         AND COALESCE(t.event_kind, 'transfer') = 'transfer'
         AND t.from_address IS DISTINCT FROM t.to_address
         AND t.from_address ~ '${WALLET_ADDRESS_REGEX}'
         AND t.to_address ~ '${WALLET_ADDRESS_REGEX}'
         AND t.timestamp >= ((NOW() AT TIME ZONE 'UTC')::date - ($2::integer - 1) * INTERVAL '1 day')
         AND COALESCE(t.amount_normalized, 0::numeric) > 0::numeric
       ORDER BY t.amount_normalized DESC, t.timestamp DESC
       LIMIT $3`,
      [tokenSymbol, safeDays, safeLimit],
    );
    if (fallbackRes.rows.length > whaleRows.length) {
      whaleRows = [...fallbackRes.rows].sort(
        (a, b) =>
          new Date(b.timestamp).getTime() - new Date(a.timestamp).getTime(),
      );
    }
  }

  const dexMap = new Map<string, TokenDexFlowDayRecord>();
  for (const row of dexDailyRes.rows) {
    const bucketDate = String(row.bucket_date || "").slice(0, 10);
    const buyVolume = Math.max(0, Number(row.buy_volume ?? 0));
    const sellVolume = Math.max(0, Number(row.sell_volume ?? 0));
    dexMap.set(bucketDate, {
      bucketDate,
      buyVolume,
      sellVolume,
      netFlow: buyVolume - sellVolume,
      buyCount: Math.max(0, Number(row.buy_count ?? 0)),
      sellCount: Math.max(0, Number(row.sell_count ?? 0)),
      uniqueSwappers: Math.max(0, Number(row.unique_swappers ?? 0)),
    });
  }

  let totalBuyVolume = 0;
  let totalSellVolume = 0;
  let totalBuyCount = 0;
  let totalSellCount = 0;
  const dexDaily: TokenDexFlowDayRecord[] = dateSeries.map((bucketDate) => {
    const entry = dexMap.get(bucketDate);
    if (entry) {
      totalBuyVolume += entry.buyVolume;
      totalSellVolume += entry.sellVolume;
      totalBuyCount += entry.buyCount;
      totalSellCount += entry.sellCount;
      return entry;
    }
    return {
      bucketDate,
      buyVolume: 0,
      sellVolume: 0,
      netFlow: 0,
      buyCount: 0,
      sellCount: 0,
      uniqueSwappers: 0,
    };
  });

  const exchangeMap = new Map<string, TokenExchangeFlowDayRecord>();
  for (const row of exchangeDailyRes.rows) {
    const bucketDate = String(row.bucket_date || "").slice(0, 10);
    const inflowVolume = Math.max(0, Number(row.inflow_volume ?? 0));
    const outflowVolume = Math.max(0, Number(row.outflow_volume ?? 0));
    exchangeMap.set(bucketDate, {
      bucketDate,
      inflowVolume,
      outflowVolume,
      netFlow: inflowVolume - outflowVolume,
      inflowCount: Math.max(0, Number(row.inflow_count ?? 0)),
      outflowCount: Math.max(0, Number(row.outflow_count ?? 0)),
    });
  }

  let totalInflowVolume = 0;
  let totalOutflowVolume = 0;
  let totalInflowCount = 0;
  let totalOutflowCount = 0;
  const exchangeDaily: TokenExchangeFlowDayRecord[] = dateSeries.map(
    (bucketDate) => {
      const entry = exchangeMap.get(bucketDate);
      if (entry) {
        totalInflowVolume += entry.inflowVolume;
        totalOutflowVolume += entry.outflowVolume;
        totalInflowCount += entry.inflowCount;
        totalOutflowCount += entry.outflowCount;
        return entry;
      }
      return {
        bucketDate,
        inflowVolume: 0,
        outflowVolume: 0,
        netFlow: 0,
        inflowCount: 0,
        outflowCount: 0,
      };
    },
  );

  const entityFlowStats = new Map<
    string,
    { inflowVolume: number; outflowVolume: number; txCount: number }
  >();
  for (const row of [...dexEntitiesRes.rows, ...exchangeEntitiesRes.rows]) {
    const addr = String(row.entity_address || "").trim();
    if (!addr) continue;
    entityFlowStats.set(addr, {
      inflowVolume: Math.max(0, Number(row.inflow_volume ?? 0)),
      outflowVolume: Math.max(0, Number(row.outflow_volume ?? 0)),
      txCount: Math.max(0, Number(row.tx_count ?? 0)),
    });
  }

  const entities: TokenFlowEntityRecord[] = Array.from(entityMetaMap.values())
    .map((meta) => {
      const stats = entityFlowStats.get(meta.address);
      const inflowVolume = stats?.inflowVolume ?? 0;
      const outflowVolume = stats?.outflowVolume ?? 0;
      return {
        address: meta.address,
        label: meta.label,
        labelType: meta.labelType,
        category: meta.category,
        inflowVolume,
        outflowVolume,
        netFlow: inflowVolume - outflowVolume,
        txCount: stats?.txCount ?? 0,
        currentBalance: meta.currentBalance,
      };
    })
    .filter((entity) => entity.txCount > 0 || entity.currentBalance > 0)
    .sort(
      (a, b) =>
        b.inflowVolume +
        b.outflowVolume -
        (a.inflowVolume + a.outflowVolume) ||
        b.currentBalance - a.currentBalance,
    )
    .slice(0, 15);

  const whaleTransfers: TokenWhaleTransferRecord[] = whaleRows.map((row) => {
    const fromAddress = String(row.from_address || "").trim();
    const toAddress = String(row.to_address || "").trim();
    const amount = Math.max(0, Number(row.amount_normalized ?? 0));
    const shareOfSupplyPct =
      trackedSupply > 0
        ? Math.min(
            100,
            Math.round(((amount / trackedSupply) * 100) * 1000) / 1000,
          )
        : 0;
    const rawTs = row.timestamp ? new Date(row.timestamp) : new Date(0);
    const timestamp = Number.isNaN(rawTs.getTime())
      ? new Date(0).toISOString()
      : rawTs.toISOString();

    return {
      txHash: String(row.tx_hash || ""),
      eventIndex: Number(row.event_index ?? 0),
      timestamp,
      fromAddress,
      fromLabel: row.from_label ? String(row.from_label) : null,
      fromLabelType: row.from_label_type ? String(row.from_label_type) : null,
      toAddress,
      toLabel: row.to_label ? String(row.to_label) : null,
      toLabelType: row.to_label_type ? String(row.to_label_type) : null,
      amount,
      shareOfSupplyPct,
      category: classifyFlowCategory({
        fromAddress,
        toAddress,
        poolSet,
        exchangeSet,
      }),
    };
  });

  return {
    tokenSymbol,
    days: safeDays,
    trackedSupply,
    whaleThresholdAmount,
    whaleThresholdPct: WHALE_THRESHOLD_PCT,
    dex: {
      poolAddresses,
      totalBuyVolume,
      totalSellVolume,
      netFlow: totalBuyVolume - totalSellVolume,
      totalBuyCount,
      totalSellCount,
      uniqueSwappers: Math.max(
        0,
        Number(dexOverallRes.rows[0]?.unique_swappers ?? 0),
      ),
      daily: dexDaily,
    },
    exchange: {
      trackedEntityCount: exchangeAddresses.length,
      totalInflowVolume,
      totalOutflowVolume,
      netFlow: totalInflowVolume - totalOutflowVolume,
      totalInflowCount,
      totalOutflowCount,
      daily: exchangeDaily,
    },
    entities,
    whaleTransfers,
    computedAt: new Date().toISOString(),
  };
}

function mapLabelTransitionRow(row: QueryResultRow): TokenLabelTransitionRecord {
  const rawDate = row.changed_at ? new Date(row.changed_at) : new Date(0);
  const changedAt = Number.isNaN(rawDate.getTime())
    ? new Date(0).toISOString()
    : rawDate.toISOString();
  const confidenceRaw = Number(row.label_confidence);
  return {
    id: String(row.id ?? ""),
    address: String(row.address ?? ""),
    previousLabel: row.previous_label ? String(row.previous_label) : null,
    previousLabelType: row.previous_label_type
      ? String(row.previous_label_type)
      : null,
    newLabel: row.new_label ? String(row.new_label) : null,
    newLabelType: row.new_label_type ? String(row.new_label_type) : null,
    labelSource: row.label_source ? String(row.label_source) : null,
    labelConfidence: Number.isFinite(confidenceRaw) ? confidenceRaw : null,
    changedAt,
  };
}

export interface ComputedCentralityNode {
  address: string;
  degree: number;
  totalVolume: number;
  twoHopReach: number;
  pageRankScore: number;
  centralityScore: number;
  rank: number;
}

export function computeNetworkCentrality(
  edges: Array<{
    address: string;
    counterparty: string;
    totalVolume: number;
  }>,
  limit = 15,
): {
  totalConnectedNodes: number;
  rankedMap: Map<string, ComputedCentralityNode>;
  topNodes: ComputedCentralityNode[];
} {
  const adj = new Map<string, Map<string, number>>();
  for (const edge of Array.isArray(edges) ? edges : []) {
    const a = String(edge?.address || "").trim();
    const b = String(edge?.counterparty || "").trim();
    if (!a || !b || a === b) continue;
    const vol = Math.max(0, Number(edge?.totalVolume) || 0);

    let mapA = adj.get(a);
    if (!mapA) {
      mapA = new Map();
      adj.set(a, mapA);
    }
    const existingA = mapA.get(b) ?? 0;
    if (vol >= existingA) mapA.set(b, vol);

    let mapB = adj.get(b);
    if (!mapB) {
      mapB = new Map();
      adj.set(b, mapB);
    }
    const existingB = mapB.get(a) ?? 0;
    if (vol >= existingB) mapB.set(a, vol);
  }

  const nodeIds = Array.from(adj.keys());
  const n = nodeIds.length;
  if (n === 0) {
    return {
      totalConnectedNodes: 0,
      rankedMap: new Map(),
      topNodes: [],
    };
  }

  const degreeById = new Map<string, number>();
  const volumeById = new Map<string, number>();
  const weightSumById = new Map<string, number>();

  for (const id of nodeIds) {
    const neighbors = adj.get(id)!;
    degreeById.set(id, neighbors.size);
    let volSum = 0;
    let wSum = 0;
    for (const v of neighbors.values()) {
      volSum += v;
      wSum += Math.log1p(v) + 1;
    }
    volumeById.set(id, volSum);
    weightSumById.set(id, wSum > 0 ? wSum : 1);
  }

  let ranks = new Map<string, number>();
  const initVal = 1 / n;
  for (const id of nodeIds) {
    ranks.set(id, initVal);
  }

  const damping = 0.85;
  const teleport = (1 - damping) / n;
  for (let iter = 0; iter < 6; iter += 1) {
    const nextRanks = new Map<string, number>();
    for (const id of nodeIds) {
      nextRanks.set(id, teleport);
    }
    for (const id of nodeIds) {
      const currRank = ranks.get(id) ?? 0;
      const wSum = weightSumById.get(id) ?? 1;
      const neighbors = adj.get(id)!;
      for (const [nbId, vol] of neighbors.entries()) {
        const weight = Math.log1p(vol) + 1;
        nextRanks.set(
          nbId,
          (nextRanks.get(nbId) ?? teleport) + damping * currRank * (weight / wSum),
        );
      }
    }
    ranks = nextRanks;
  }

  let maxDegree = 1;
  let maxVolume = 1;
  let maxPageRank = 1e-9;
  for (const id of nodeIds) {
    maxDegree = Math.max(maxDegree, degreeById.get(id) ?? 0);
    maxVolume = Math.max(maxVolume, volumeById.get(id) ?? 0);
    maxPageRank = Math.max(maxPageRank, ranks.get(id) ?? 0);
  }

  const logMaxDegree = Math.log1p(maxDegree) || 1;
  const logMaxVolume = Math.log1p(maxVolume) || 1;

  const computedList: ComputedCentralityNode[] = nodeIds.map((id) => {
    const degree = degreeById.get(id) ?? 0;
    const totalVolume = volumeById.get(id) ?? 0;
    const pageRankScore = ranks.get(id) ?? 0;
    let twoHopReach = 0;
    for (const nbId of adj.get(id)!.keys()) {
      twoHopReach += degreeById.get(nbId) ?? 0;
    }

    const degNorm = Math.log1p(degree) / logMaxDegree;
    const volNorm = Math.log1p(totalVolume) / logMaxVolume;
    const prNorm = pageRankScore / maxPageRank;
    const centralityScore =
      Math.round((degNorm * 40 + volNorm * 35 + prNorm * 25) * 10) / 10;

    return {
      address: id,
      degree,
      totalVolume,
      twoHopReach,
      pageRankScore: Math.round(pageRankScore * 100000) / 100000,
      centralityScore,
      rank: 0,
    };
  });

  computedList.sort(
    (a, b) =>
      b.centralityScore - a.centralityScore ||
      b.degree - a.degree ||
      b.totalVolume - a.totalVolume ||
      a.address.localeCompare(b.address),
  );

  const rankedMap = new Map<string, ComputedCentralityNode>();
  computedList.forEach((node, index) => {
    node.rank = index + 1;
    rankedMap.set(node.address, node);
  });

  const safeLimit = Math.max(1, Math.min(100, Math.floor(limit || 15)));
  return {
    totalConnectedNodes: n,
    rankedMap,
    topNodes: computedList.slice(0, safeLimit),
  };
}

export async function getTokenNetworkAnalytics(
  tokenSymbol: string,
  options: {
    includeContracts?: boolean;
    limit?: number;
    queryImpl?: SqlQueryFn;
  } = {},
): Promise<TokenNetworkAnalyticsRecord> {
  const includeContracts = Boolean(options.includeContracts);
  const safeLimit = Math.max(5, Math.min(50, Math.floor(options.limit || 15)));
  const queryImpl =
    options.queryImpl ?? databasePool.query.bind(databasePool);
  const addressRegex = includeContracts
    ? WALLET_ADDRESS_REGEX
    : USER_WALLET_ADDRESS_REGEX;

  const [
    baseStatsResult,
    overlapResult,
    smartMoneyResult,
    edgesResult,
    transitionsResult,
  ] = await Promise.all([
    queryImpl(
      `WITH base_holders AS (
         SELECT address, COALESCE(balance_normalized, 0::numeric) AS balance_normalized
         FROM public.nodes
         WHERE token_symbol = $1
           AND address <> '${NULL_BURN_ADDRESS}'
           AND address ~ $2
           AND COALESCE(balance_normalized, 0::numeric) > 0::numeric
       ),
       multi_holders AS (
         SELECT COUNT(DISTINCT n.address)::integer AS multi_count
         FROM public.nodes n
         INNER JOIN base_holders bh ON bh.address = n.address
         WHERE n.token_symbol <> $1
           AND COALESCE(n.balance_normalized, 0::numeric) > 0::numeric
       )
       SELECT
         (SELECT COUNT(*)::integer FROM base_holders) AS base_holder_count,
         (SELECT COALESCE(SUM(balance_normalized), 0::numeric) FROM base_holders) AS base_supply,
         (SELECT multi_count FROM multi_holders) AS multi_token_holder_count`,
      [tokenSymbol, addressRegex],
    ),
    queryImpl(
      `WITH base_holders AS (
         SELECT address, COALESCE(balance_normalized, 0::numeric) AS balance_normalized
         FROM public.nodes
         WHERE token_symbol = $1
           AND address <> '${NULL_BURN_ADDRESS}'
           AND address ~ $2
           AND COALESCE(balance_normalized, 0::numeric) > 0::numeric
       ),
       other_counts AS (
         SELECT token_symbol, COUNT(*)::integer AS other_holders
         FROM public.nodes
         WHERE token_symbol <> $1
           AND address <> '${NULL_BURN_ADDRESS}'
           AND address ~ $2
           AND COALESCE(balance_normalized, 0::numeric) > 0::numeric
         GROUP BY token_symbol
       )
       SELECT
         n.token_symbol,
         COUNT(*)::integer AS shared_holders,
         COALESCE(oc.other_holders, COUNT(*)::integer) AS other_holders,
         COALESCE(SUM(bh.balance_normalized), 0::numeric) AS shared_base_balance
       FROM public.nodes n
       INNER JOIN base_holders bh ON bh.address = n.address
       LEFT JOIN other_counts oc ON oc.token_symbol = n.token_symbol
       WHERE n.token_symbol <> $1
         AND COALESCE(n.balance_normalized, 0::numeric) > 0::numeric
       GROUP BY n.token_symbol, oc.other_holders
       ORDER BY shared_holders DESC, shared_base_balance DESC
       LIMIT 12`,
      [tokenSymbol, addressRegex],
    ),
    queryImpl(
      `WITH base_holders AS (
         SELECT
           address,
           label,
           label_type,
           COALESCE(balance_normalized, 0::numeric) AS balance_normalized
         FROM public.nodes
         WHERE token_symbol = $1
           AND address <> '${NULL_BURN_ADDRESS}'
           AND address ~ $2
           AND COALESCE(balance_normalized, 0::numeric) > 0::numeric
       )
       SELECT
         bh.address,
         bh.label,
         bh.label_type,
         bh.balance_normalized AS base_balance,
         COUNT(DISTINCT n.token_symbol)::integer AS token_count,
         COALESCE(
           JSON_AGG(
             JSON_BUILD_OBJECT(
               'tokenSymbol', n.token_symbol,
               'balance', COALESCE(n.balance_normalized, 0::numeric)
             )
             ORDER BY COALESCE(n.balance_normalized, 0::numeric) DESC
           ) FILTER (WHERE n.token_symbol <> $1),
           '[]'::json
         ) AS other_tokens
       FROM base_holders bh
       INNER JOIN public.nodes n
         ON n.address = bh.address
        AND COALESCE(n.balance_normalized, 0::numeric) > 0::numeric
       GROUP BY bh.address, bh.label, bh.label_type, bh.balance_normalized
       HAVING COUNT(DISTINCT n.token_symbol) >= 2
       ORDER BY COUNT(DISTINCT n.token_symbol) DESC, bh.balance_normalized DESC
       LIMIT $3`,
      [tokenSymbol, addressRegex, safeLimit],
    ),
    queryImpl(
      `SELECT
         address,
         counterparty,
         COALESCE(total_volume, 0::numeric) AS total_volume
       FROM public.address_connections
       WHERE token_symbol = $1
         AND address < counterparty
         AND address <> '${NULL_BURN_ADDRESS}'
         AND counterparty <> '${NULL_BURN_ADDRESS}'
         AND address ~ $2
         AND counterparty ~ $2
       ORDER BY total_volume DESC
       LIMIT 8000`,
      [tokenSymbol, addressRegex],
    ),
    queryImpl(
      `SELECT
         id,
         address,
         previous_label,
         previous_label_type,
         new_label,
         new_label_type,
         label_source,
         label_confidence,
         changed_at
       FROM public.node_label_history
       WHERE token_symbol = $1
         AND (
           COALESCE(previous_label_type, '') IS DISTINCT FROM COALESCE(new_label_type, '')
           OR COALESCE(previous_label, '') IS DISTINCT FROM COALESCE(new_label, '')
         )
       ORDER BY changed_at DESC
       LIMIT 30`,
      [tokenSymbol],
    ),
  ]);

  const baseStats = baseStatsResult.rows[0] ?? {};
  const baseHolderCount = Math.max(0, Number(baseStats.base_holder_count ?? 0));
  const baseSupply = Math.max(0, Number(baseStats.base_supply ?? 0));
  const multiTokenHolderCount = Math.max(
    0,
    Number(baseStats.multi_token_holder_count ?? 0),
  );
  const multiTokenSharePct =
    baseHolderCount > 0
      ? Math.round(((multiTokenHolderCount / baseHolderCount) * 100) * 10) / 10
      : 0;

  const overlapPairs: TokenOverlapPairRecord[] = overlapResult.rows.map((row) => {
    const sharedHolders = Math.max(0, Number(row.shared_holders ?? 0));
    const otherTokenHolders = Math.max(
      sharedHolders,
      Number(row.other_holders ?? 0),
    );
    const sharedBaseBalance = Math.max(
      0,
      Number(row.shared_base_balance ?? 0),
    );
    const unionCount = baseHolderCount + otherTokenHolders - sharedHolders;
    const baseOverlapPct =
      baseHolderCount > 0
        ? Math.round(((sharedHolders / baseHolderCount) * 100) * 10) / 10
        : 0;
    const jaccardPct =
      unionCount > 0
        ? Math.round(((sharedHolders / unionCount) * 100) * 10) / 10
        : 0;
    const sharedBaseSupplyPct =
      baseSupply > 0
        ? Math.round(((sharedBaseBalance / baseSupply) * 100) * 10) / 10
        : 0;

    return {
      tokenSymbol: String(row.token_symbol ?? ""),
      sharedHolders,
      otherTokenHolders,
      baseOverlapPct,
      jaccardPct,
      sharedBaseBalance,
      sharedBaseSupplyPct,
    };
  });

  const smartMoneyHolders: TokenMultiTokenWhaleRecord[] =
    smartMoneyResult.rows.map((row) => {
      const baseBalance = Math.max(0, Number(row.base_balance ?? 0));
      const rawOther = Array.isArray(row.other_tokens) ? row.other_tokens : [];
      const otherTokens = rawOther
        .slice(0, 6)
        .map((item) => ({
          tokenSymbol: String(
            (item as { tokenSymbol?: unknown })?.tokenSymbol ?? "",
          ),
          balance: Math.max(
            0,
            Number((item as { balance?: unknown })?.balance ?? 0),
          ),
        }))
        .filter((item) => item.tokenSymbol && item.balance > 0);

      return {
        address: String(row.address ?? ""),
        label: row.label ? String(row.label) : null,
        labelType: row.label_type ? String(row.label_type) : null,
        baseBalance,
        baseSharePct:
          baseSupply > 0
            ? Math.round(((baseBalance / baseSupply) * 100) * 100) / 100
            : 0,
        tokenCount: Math.max(1, Number(row.token_count ?? 1)),
        otherTokens,
      };
    });

  const computedCentrality = computeNetworkCentrality(
    edgesResult.rows.map((row) => ({
      address: String(row.address ?? ""),
      counterparty: String(row.counterparty ?? ""),
      totalVolume: Number(row.total_volume ?? 0),
    })),
    safeLimit,
  );

  let topCentralityMetaMap = new Map<
    string,
    { label: string | null; labelType: string | null; balance: number }
  >();
  if (computedCentrality.topNodes.length > 0) {
    const metaRes = await queryImpl(
      `SELECT
         address,
         label,
         label_type,
         COALESCE(balance_normalized, 0::numeric) AS balance_normalized
       FROM public.nodes
       WHERE token_symbol = $1
         AND address = ANY($2::text[])`,
      [tokenSymbol, computedCentrality.topNodes.map((n) => n.address)],
    );
    topCentralityMetaMap = new Map(
      metaRes.rows.map((row) => [
        String(row.address ?? ""),
        {
          label: row.label ? String(row.label) : null,
          labelType: row.label_type ? String(row.label_type) : null,
          balance: Math.max(0, Number(row.balance_normalized ?? 0)),
        },
      ]),
    );
  }

  const topNodes: TokenCentralityNodeRecord[] =
    computedCentrality.topNodes.map((node) => {
      const meta = topCentralityMetaMap.get(node.address);
      return {
        address: node.address,
        label: meta?.label ?? null,
        labelType: meta?.labelType ?? null,
        balance: meta?.balance ?? 0,
        degree: node.degree,
        totalVolume: node.totalVolume,
        twoHopReach: node.twoHopReach,
        pageRankScore: node.pageRankScore,
        centralityScore: node.centralityScore,
        rank: node.rank,
      };
    });

  const labelTransitions = transitionsResult.rows.map(mapLabelTransitionRow);

  return {
    tokenSymbol,
    includeContracts,
    baseHolderCount,
    multiTokenHolderCount,
    multiTokenSharePct,
    overlapPairs,
    smartMoneyHolders,
    centrality: {
      totalConnectedNodes: computedCentrality.totalConnectedNodes,
      topNodes,
    },
    labelTransitions,
    computedAt: new Date().toISOString(),
  };
}

export async function getWalletIntel(
  tokenSymbol: string,
  address: string,
  queryImpl: SqlQueryFn = databasePool.query.bind(databasePool),
): Promise<WalletIntelRecord> {
  const [holdingsRes, edgesRes, labelHistoryRes] = await Promise.all([
    queryImpl(
      `SELECT
         n.token_symbol,
         COALESCE(n.balance_normalized, 0::numeric) AS balance_normalized,
         n.label,
         n.label_type,
         COALESCE(tm.current_supply_normalized::numeric, 0::numeric) AS current_supply
       FROM public.nodes n
       LEFT JOIN public.token_metadata tm
         ON tm.token_symbol = n.token_symbol
       WHERE n.address = $1
         AND COALESCE(n.balance_normalized, 0::numeric) > 0::numeric
       ORDER BY (n.token_symbol = $2) DESC, n.balance_normalized DESC
       LIMIT 25`,
      [address, tokenSymbol],
    ),
    queryImpl(
      `SELECT
         address,
         counterparty,
         COALESCE(total_volume, 0::numeric) AS total_volume
       FROM public.address_connections
       WHERE token_symbol = $1
         AND address < counterparty
         AND address <> '${NULL_BURN_ADDRESS}'
         AND counterparty <> '${NULL_BURN_ADDRESS}'
         AND address ~ '${WALLET_ADDRESS_REGEX}'
         AND counterparty ~ '${WALLET_ADDRESS_REGEX}'
       ORDER BY total_volume DESC
       LIMIT 8000`,
      [tokenSymbol],
    ),
    queryImpl(
      `SELECT
         id,
         address,
         previous_label,
         previous_label_type,
         new_label,
         new_label_type,
         label_source,
         label_confidence,
         changed_at
       FROM public.node_label_history
       WHERE token_symbol = $1
         AND address = $2
         AND (
           COALESCE(previous_label_type, '') IS DISTINCT FROM COALESCE(new_label_type, '')
           OR COALESCE(previous_label, '') IS DISTINCT FROM COALESCE(new_label, '')
         )
       ORDER BY changed_at DESC
       LIMIT 20`,
      [tokenSymbol, address],
    ),
  ]);

  const holdings: WalletPortfolioHoldingRecord[] = holdingsRes.rows.map((row) => {
    const sym = String(row.token_symbol ?? "");
    const balance = Math.max(0, Number(row.balance_normalized ?? 0));
    const supply = Math.max(0, Number(row.current_supply ?? 0));
    return {
      tokenSymbol: sym,
      balance,
      sharePct:
        supply > 0
          ? Math.min(100, Math.round(((balance / supply) * 100) * 100) / 100)
          : 0,
      label: row.label ? String(row.label) : null,
      labelType: row.label_type ? String(row.label_type) : null,
      isCurrentToken: sym === tokenSymbol,
    };
  });

  const computedCentrality = computeNetworkCentrality(
    edgesRes.rows.map((row) => ({
      address: String(row.address ?? ""),
      counterparty: String(row.counterparty ?? ""),
      totalVolume: Number(row.total_volume ?? 0),
    })),
    15,
  );
  const walletCentrality = computedCentrality.rankedMap.get(address);

  return {
    tokenSymbol,
    address,
    holdings,
    centrality: walletCentrality
      ? {
          rank: walletCentrality.rank,
          totalConnectedNodes: computedCentrality.totalConnectedNodes,
          centralityScore: walletCentrality.centralityScore,
          degree: walletCentrality.degree,
          totalVolume: walletCentrality.totalVolume,
          twoHopReach: walletCentrality.twoHopReach,
        }
      : null,
    labelHistory: labelHistoryRes.rows.map(mapLabelTransitionRow),
    computedAt: new Date().toISOString(),
  };
}
