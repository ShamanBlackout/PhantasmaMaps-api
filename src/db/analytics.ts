import { type QueryResultRow } from "pg";
import {
  type TokenDailyMetricsRecord,
  type TokenTopMoverRecord,
} from "../phantasma.types";
import { databasePool, withDatabaseTransaction } from "./connection";
import { getAvailableTokens } from "./graphQueries";

const WALLET_ADDRESS_REGEX = "^[PS][a-zA-Z0-9]{20,}$";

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
           SUM(balance_normalized) OVER () AS balance_total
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
               WHEN MAX(balance_total) > 0
                 THEN LEAST(100::numeric, GREATEST(0::numeric, (SUM(CASE WHEN rank_desc <= 10 THEN balance_normalized ELSE 0::numeric END) / MAX(balance_total)) * 100::numeric))
               ELSE 0::numeric
             END,
             0::numeric
           )
           FROM ranked_balances
         ),
         (
           SELECT COALESCE(
             CASE
               WHEN MAX(balance_total) > 0
                 THEN LEAST(100::numeric, GREATEST(0::numeric, (SUM(CASE WHEN rank_desc <= 50 THEN balance_normalized ELSE 0::numeric END) / MAX(balance_total)) * 100::numeric))
               ELSE 0::numeric
             END,
             0::numeric
           )
           FROM ranked_balances
         ),
         (
           SELECT COALESCE(
             CASE
               WHEN MAX(balance_total) > 0
                 THEN LEAST(100::numeric, GREATEST(0::numeric, (MAX(CASE WHEN rank_desc = 1 THEN balance_normalized ELSE 0::numeric END) / MAX(balance_total)) * 100::numeric))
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
