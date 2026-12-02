import { databasePool } from "./database";
import { executeLabelingPipeline } from "./labelingDryRun";

const MONTHLY_LABELING_ADVISORY_LOCK_ID = 73421901;

export type MonthlyLabelingConfig = {
  enabled: boolean;
  dayOfMonthUtc: number;
  hourUtc: number;
  maxUpdates: number;
  minConfidence: number;
  checkIntervalMs: number;
  retryCooldownMs: number;
};

export type MonthlyLabelingResult = {
  status:
    | "disabled"
    | "throttled"
    | "not_due"
    | "lock_busy"
    | "ran"
    | "error";
  lastRunAt?: string | null;
  appliedRows?: number;
  persistedRows?: number;
  error?: string;
};

type AdvisoryLockHandle = {
  release: () => Promise<void>;
};

export type MonthlyLabelingDeps = {
  config?: Partial<MonthlyLabelingConfig>;
  now?: () => Date;
  getLastRunAt?: () => Promise<Date | null>;
  acquireLock?: () => Promise<AdvisoryLockHandle | null>;
  runLabeling?: () => Promise<{
    metadata?: {
      appliedRows?: number;
      persistedRows?: number;
      totalCandidates?: number;
    };
  }>;
};

function readBoolEnv(name: string, fallback: boolean): boolean {
  const raw = String(process.env[name] ?? "").trim().toLowerCase();
  if (!raw) return fallback;
  if (raw === "false" || raw === "0" || raw === "no" || raw === "off") {
    return false;
  }
  if (raw === "true" || raw === "1" || raw === "yes" || raw === "on") {
    return true;
  }
  return fallback;
}

function readClampedIntEnv(
  name: string,
  fallback: number,
  min: number,
  max: number,
): number {
  const raw = String(process.env[name] ?? "").trim();
  if (!raw) return fallback;
  const parsed = Math.floor(Number(raw));
  if (!Number.isFinite(parsed)) return fallback;
  return Math.max(min, Math.min(max, parsed));
}

function readClampedNumberEnv(
  name: string,
  fallback: number,
  min: number,
  max: number,
): number {
  const raw = String(process.env[name] ?? "").trim();
  if (!raw) return fallback;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed)) return fallback;
  return Math.max(min, Math.min(max, parsed));
}

export function readMonthlyLabelingConfigFromEnv(): MonthlyLabelingConfig {
  return {
    enabled: readBoolEnv("PHANTASMA_MONTHLY_LABELING_ENABLED", true),
    dayOfMonthUtc: readClampedIntEnv(
      "PHANTASMA_MONTHLY_LABELING_DAY_UTC",
      1,
      1,
      28,
    ),
    hourUtc: readClampedIntEnv("PHANTASMA_MONTHLY_LABELING_HOUR_UTC", 5, 0, 23),
    maxUpdates: readClampedIntEnv(
      "PHANTASMA_MONTHLY_LABELING_MAX_UPDATES",
      5000,
      1,
      100_000,
    ),
    minConfidence: readClampedNumberEnv(
      "PHANTASMA_MONTHLY_LABELING_MIN_CONFIDENCE",
      0.75,
      0,
      1,
    ),
    checkIntervalMs: readClampedIntEnv(
      "PHANTASMA_MONTHLY_LABELING_CHECK_INTERVAL_MS",
      600_000,
      1000,
      86_400_000,
    ),
    retryCooldownMs: readClampedIntEnv(
      "PHANTASMA_MONTHLY_LABELING_RETRY_COOLDOWN_MS",
      3_600_000,
      1000,
      86_400_000,
    ),
  };
}

/**
 * Returns true if the current month's scheduled UTC trigger has arrived and
 * the most recent recorded labeling run happened strictly before that trigger.
 */
export function isMonthlyLabelingDue(
  now: Date,
  lastRunAt: Date | null,
  schedule: { dayOfMonthUtc: number; hourUtc: number },
): boolean {
  const day = Math.max(1, Math.min(28, Math.floor(schedule.dayOfMonthUtc)));
  const hour = Math.max(0, Math.min(23, Math.floor(schedule.hourUtc)));
  const scheduledTriggerMs = Date.UTC(
    now.getUTCFullYear(),
    now.getUTCMonth(),
    day,
    hour,
    0,
    0,
  );

  if (now.getTime() < scheduledTriggerMs) {
    return false;
  }

  if (lastRunAt === null) {
    return true;
  }

  return lastRunAt.getTime() < scheduledTriggerMs;
}

export async function getLastLabelingRunAt(
  queryFn: (
    text: string,
  ) => Promise<{ rows: Array<{ last_labeled_at?: string | Date | null }> }> = (
    text,
  ) => databasePool.query(text),
): Promise<Date | null> {
  const result = await queryFn(
    `SELECT GREATEST(
       (SELECT MAX(computed_at) FROM public.node_label_scores),
       (SELECT MAX(label_updated_at) FROM public.nodes WHERE label_updated_at IS NOT NULL)
     ) AS last_labeled_at`,
  );
  const rawValue = result.rows[0]?.last_labeled_at;
  if (!rawValue) {
    return null;
  }
  const parsed = rawValue instanceof Date ? rawValue : new Date(String(rawValue));
  return Number.isNaN(parsed.getTime()) ? null : parsed;
}

async function acquireMonthlyLabelingAdvisoryLock(): Promise<AdvisoryLockHandle | null> {
  const client = await databasePool.connect();
  try {
    const lockResult = await client.query<{ locked: boolean }>(
      "SELECT pg_try_advisory_lock($1) AS locked",
      [MONTHLY_LABELING_ADVISORY_LOCK_ID],
    );
    if (!lockResult.rows[0]?.locked) {
      client.release();
      return null;
    }

    return {
      release: async () => {
        try {
          await client.query("SELECT pg_advisory_unlock($1)", [
            MONTHLY_LABELING_ADVISORY_LOCK_ID,
          ]);
        } finally {
          client.release();
        }
      },
    };
  } catch (error) {
    client.release();
    throw error;
  }
}

export function createMonthlyLabelingScheduler(deps: MonthlyLabelingDeps = {}) {
  const resolvedConfig: MonthlyLabelingConfig = {
    ...readMonthlyLabelingConfigFromEnv(),
    ...deps.config,
  };
  const nowFn = deps.now ?? (() => new Date());
  const getLastRunAtFn = deps.getLastRunAt ?? (() => getLastLabelingRunAt());
  const acquireLockFn =
    deps.acquireLock ?? (() => acquireMonthlyLabelingAdvisoryLock());
  const runLabelingFn =
    deps.runLabeling ??
    (() =>
      executeLabelingPipeline({
        effectiveWindowDays: null,
        tokenFilter: null,
        topLimitPerToken: 25,
        persistScores: true,
        applyLabels: true,
        includeNormalLabels: false,
        protectManualLabels: true,
        minConfidence: resolvedConfig.minConfidence,
        maxUpdates: resolvedConfig.maxUpdates,
        clearStaleLabels: true,
        changedBy: "monthlyLabelingScheduler",
        batchTokens: true,
        writeOutputFile: false,
      }));

  let lastCheckAtMs = -Infinity;
  let lastErrorAtMs = -Infinity;
  let inFlight: Promise<MonthlyLabelingResult> | null = null;

  return async function maybeRunMonthlyLabeling(): Promise<MonthlyLabelingResult> {
    if (!resolvedConfig.enabled) {
      return { status: "disabled" };
    }

    if (inFlight) {
      return inFlight;
    }

    const currentNow = nowFn();
    const currentMs = currentNow.getTime();
    if (currentMs - lastErrorAtMs < resolvedConfig.retryCooldownMs) {
      return { status: "throttled" };
    }
    if (currentMs - lastCheckAtMs < resolvedConfig.checkIntervalMs) {
      return { status: "throttled" };
    }

    lastCheckAtMs = currentMs;

    inFlight = (async (): Promise<MonthlyLabelingResult> => {
      try {
        const lastRunAt = await getLastRunAtFn();
        if (
          !isMonthlyLabelingDue(currentNow, lastRunAt, {
            dayOfMonthUtc: resolvedConfig.dayOfMonthUtc,
            hourUtc: resolvedConfig.hourUtc,
          })
        ) {
          return {
            status: "not_due",
            lastRunAt: lastRunAt ? lastRunAt.toISOString() : null,
          };
        }

        const lock = await acquireLockFn();
        if (!lock) {
          return { status: "lock_busy" };
        }

        try {
          // Re-check after acquiring the distributed lock in case another worker just finished.
          const postLockLastRun = await getLastRunAtFn();
          const postLockNow = nowFn();
          if (
            !isMonthlyLabelingDue(postLockNow, postLockLastRun, {
              dayOfMonthUtc: resolvedConfig.dayOfMonthUtc,
              hourUtc: resolvedConfig.hourUtc,
            })
          ) {
            return {
              status: "not_due",
              lastRunAt: postLockLastRun ? postLockLastRun.toISOString() : null,
            };
          }

          console.log(
            `[monthlyLabeling] Starting monthly wallet labeling run (dayUtc=${resolvedConfig.dayOfMonthUtc}, hourUtc=${resolvedConfig.hourUtc}, lastRunAt=${postLockLastRun?.toISOString() ?? "never"})`,
          );
          const output = await runLabelingFn();
          const appliedRows = Number(output?.metadata?.appliedRows ?? 0);
          const persistedRows = Number(output?.metadata?.persistedRows ?? 0);
          console.log(
            `[monthlyLabeling] Completed monthly wallet labeling (persisted=${persistedRows}, applied=${appliedRows})`,
          );
          return {
            status: "ran",
            appliedRows,
            persistedRows,
          };
        } finally {
          await lock.release();
        }
      } catch (error: unknown) {
        lastErrorAtMs = nowFn().getTime();
        const message =
          error instanceof Error ? error.message : String(error);
        console.error("[monthlyLabeling] Monthly wallet labeling failed:", error);
        return { status: "error", error: message };
      } finally {
        inFlight = null;
      }
    })();

    return inFlight;
  };
}

export const maybeRunMonthlyLabeling = createMonthlyLabelingScheduler();
