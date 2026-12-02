import test from "node:test";
import assert from "node:assert/strict";
import {
  createMonthlyLabelingScheduler,
  getLastLabelingRunAt,
  isMonthlyLabelingDue,
} from "./monthlyLabelingScheduler";

test("isMonthlyLabelingDue respects UTC day/hour trigger and catch-up semantics", () => {
  const schedule = { dayOfMonthUtc: 1, hourUtc: 5 };

  // Before the 1st at 05:00 UTC -> not due yet
  assert.equal(
    isMonthlyLabelingDue(
      new Date("2026-12-01T04:59:59.000Z"),
      new Date("2026-11-01T05:00:00.000Z"),
      schedule,
    ),
    false,
  );

  // At/after 1st 05:00 UTC with prior month run -> due
  assert.equal(
    isMonthlyLabelingDue(
      new Date("2026-12-01T05:00:00.000Z"),
      new Date("2026-11-01T05:01:00.000Z"),
      schedule,
    ),
    true,
  );

  // Already ran after this month's trigger -> not due
  assert.equal(
    isMonthlyLabelingDue(
      new Date("2026-12-15T12:00:00.000Z"),
      new Date("2026-12-01T05:00:00.000Z"),
      schedule,
    ),
    false,
  );

  // Worker restarted late on Dec 10 and Dec never ran -> catch up due
  assert.equal(
    isMonthlyLabelingDue(
      new Date("2026-12-10T12:00:00.000Z"),
      new Date("2026-11-15T05:00:00.000Z"),
      schedule,
    ),
    true,
  );

  // Never ran before -> due once trigger hour passes
  assert.equal(
    isMonthlyLabelingDue(new Date("2026-12-02T00:00:00.000Z"), null, schedule),
    true,
  );
});

test("createMonthlyLabelingScheduler skips when disabled or lock is busy, and runs once when due", async () => {
  let runCalls = 0;
  const disabledRun = createMonthlyLabelingScheduler({
    config: { enabled: false },
    runLabeling: async () => {
      runCalls += 1;
      return { metadata: { appliedRows: 10, persistedRows: 100 } };
    },
  });
  assert.deepEqual(await disabledRun(), { status: "disabled" });
  assert.equal(runCalls, 0);

  const busyRun = createMonthlyLabelingScheduler({
    config: {
      enabled: true,
      dayOfMonthUtc: 1,
      hourUtc: 5,
      checkIntervalMs: 1000,
    },
    now: () => new Date("2026-12-01T05:10:00.000Z"),
    getLastRunAt: async () => new Date("2026-11-01T05:00:00.000Z"),
    acquireLock: async () => null,
    runLabeling: async () => {
      runCalls += 1;
      return { metadata: { appliedRows: 10, persistedRows: 100 } };
    },
  });
  assert.deepEqual(await busyRun(), { status: "lock_busy" });
  assert.equal(runCalls, 0);

  let currentMs = Date.parse("2026-12-01T05:05:00.000Z");
  let lastRunAt: Date | null = new Date("2026-11-01T05:00:00.000Z");
  let released = false;

  const scheduler = createMonthlyLabelingScheduler({
    config: {
      enabled: true,
      dayOfMonthUtc: 1,
      hourUtc: 5,
      checkIntervalMs: 600_000,
    },
    now: () => new Date(currentMs),
    getLastRunAt: async () => lastRunAt,
    acquireLock: async () => ({
      release: async () => {
        released = true;
      },
    }),
    runLabeling: async () => {
      runCalls += 1;
      lastRunAt = new Date(currentMs);
      return { metadata: { appliedRows: 42, persistedRows: 350 } };
    },
  });

  const first = await scheduler();
  assert.equal(first.status, "ran");
  assert.equal(first.appliedRows, 42);
  assert.equal(first.persistedRows, 350);
  assert.equal(released, true);
  assert.equal(runCalls, 1);

  // Immediately calling again is throttled by checkIntervalMs
  assert.equal((await scheduler()).status, "throttled");

  // After checkIntervalMs passes in the same month, status is not_due
  currentMs += 600_001;
  assert.equal((await scheduler()).status, "not_due");
  assert.equal(runCalls, 1);
});

test("createMonthlyLabelingScheduler releases lock and enforces cooldown after failure", async () => {
  let currentMs = Date.parse("2026-12-02T10:00:00.000Z");
  let lockReleased = false;
  let attempts = 0;

  const scheduler = createMonthlyLabelingScheduler({
    config: {
      enabled: true,
      dayOfMonthUtc: 1,
      hourUtc: 5,
      checkIntervalMs: 1000,
      retryCooldownMs: 3_600_000,
    },
    now: () => new Date(currentMs),
    getLastRunAt: async () => null,
    acquireLock: async () => ({
      release: async () => {
        lockReleased = true;
      },
    }),
    runLabeling: async () => {
      attempts += 1;
      throw new Error("statement timeout");
    },
  });

  const result = await scheduler();
  assert.equal(result.status, "error");
  assert.equal(result.error, "statement timeout");
  assert.equal(lockReleased, true);
  assert.equal(attempts, 1);

  currentMs += 60_000;
  assert.equal((await scheduler()).status, "throttled");
  assert.equal(attempts, 1);
});

test("getLastLabelingRunAt parses GREATEST timestamp cleanly", async () => {
  const date = await getLastLabelingRunAt(async () => ({
    rows: [{ last_labeled_at: "2026-12-01T05:00:12.000Z" }],
  }));
  assert.equal(date?.toISOString(), "2026-12-01T05:00:12.000Z");

  const empty = await getLastLabelingRunAt(async () => ({
    rows: [{ last_labeled_at: null }],
  }));
  assert.equal(empty, null);
});
