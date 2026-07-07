import { Result } from '@vhs-plus/domain';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';

/** Tagged retention-store failure surfaced by the compaction worker. */
export type CompactionStoreError = Error & { readonly _tag: string };

/** The validation-compaction counters this worker logs. Mirrors the Postgres summary structurally. */
export interface CompactionSummary {
    readonly hoursRecomputed: number;
    readonly daysRecomputed: number;
    readonly partitionsDropped: number;
    readonly recomputeSkipped: boolean;
    readonly partitionsSkippedOnLock: number;
}

/** The ops-prune counters this worker logs. Mirrors the Postgres summary structurally. */
export interface PruneSummary {
    readonly collectorEventsDeleted: number;
    readonly observerStatusDeleted: number;
    readonly hourlyRollupsDeleted: number;
    readonly dailyRollupsDeleted: number;
}

/**
 * The narrow retention surface this worker drives. It mirrors the Postgres compaction facade
 * structurally, so `store.compaction` satisfies it without the worker depending on the concrete
 * store. All retention policy lives in packages/postgres; this seam only carries the two calls.
 */
export interface CompactionStore {
    runValidationCompaction(opts: {
        readonly hotWindowLedgers: number;
    }): Promise<Result<CompactionSummary, CompactionStoreError>>;
    pruneOps(opts: {
        readonly opsRetentionDays: number;
        readonly hourlyRetentionDays: number;
        readonly dailyRetentionDays: number;
    }): Promise<Result<PruneSummary, CompactionStoreError>>;
}

export interface CompactionTaskDeps {
    readonly store: CompactionStore;
    readonly intervalMs: number;
    readonly hotWindowLedgers: number;
    readonly opsRetentionDays: number;
    readonly hourlyRetentionDays: number;
    readonly dailyRetentionDays: number;
}

export function createCompactionTask(deps: CompactionTaskDeps): ScheduledTask {
    return {
        name: 'compaction',
        intervalMs: deps.intervalMs,
        // A restart or downtime leaves an aggregation and retention backlog; the first tick clears it
        // immediately. The underlying work is idempotent, so running it on start is safe.
        runOnStart: true,
        run: (ctx) => runCompaction(deps, ctx),
    };
}

async function runCompaction(deps: CompactionTaskDeps, ctx: TaskContext): Promise<void> {
    // The two steps are independent: a failed compaction must not block the prune, and vice versa.
    // Each failure is logged and the next tick retries.
    await runValidationCompaction(deps, ctx);
    // A shutdown between the steps skips the prune so the scheduler stops promptly. Both steps are
    // idempotent and the runOnStart tick clears any backlog on next boot, so skipping is safe.
    if (ctx.signal.aborted) {
        return;
    }
    await pruneOps(deps, ctx);
}

async function runValidationCompaction(deps: CompactionTaskDeps, ctx: TaskContext): Promise<void> {
    const result = await deps.store.runValidationCompaction({ hotWindowLedgers: deps.hotWindowLedgers });
    if (Result.isError(result)) {
        ctx.logger.error(
            { module: 'compaction', err: result.error, data: { step: 'validation-compaction' } },
            'validation compaction failed',
        );
        return;
    }
    const summary = result.value;
    const active = summary.hoursRecomputed > 0 || summary.daysRecomputed > 0 || summary.partitionsDropped > 0;
    const fields = {
        module: 'compaction',
        data: {
            hoursRecomputed: summary.hoursRecomputed,
            daysRecomputed: summary.daysRecomputed,
            partitionsDropped: summary.partitionsDropped,
            recomputeSkipped: summary.recomputeSkipped,
        },
    };
    // Steady-state ticks do no work, so keep them at debug and reserve info for real activity.
    if (active) {
        ctx.logger.info(fields, 'validation compaction complete');
    } else {
        ctx.logger.debug(fields, 'validation compaction complete');
    }
    if (summary.partitionsSkippedOnLock > 0) {
        // Expected while a long-running reader holds the partition; surfaced so it stays visible.
        ctx.logger.warn(
            { module: 'compaction', data: { partitionsSkippedOnLock: summary.partitionsSkippedOnLock } },
            'validation compaction skipped partitions held by a reader lock',
        );
    }
}

async function pruneOps(deps: CompactionTaskDeps, ctx: TaskContext): Promise<void> {
    const result = await deps.store.pruneOps({
        opsRetentionDays: deps.opsRetentionDays,
        hourlyRetentionDays: deps.hourlyRetentionDays,
        dailyRetentionDays: deps.dailyRetentionDays,
    });
    if (Result.isError(result)) {
        ctx.logger.error(
            { module: 'compaction', err: result.error, data: { step: 'prune-ops' } },
            'ops prune failed',
        );
        return;
    }
    const summary = result.value;
    const active =
        summary.collectorEventsDeleted > 0 ||
        summary.observerStatusDeleted > 0 ||
        summary.hourlyRollupsDeleted > 0 ||
        summary.dailyRollupsDeleted > 0;
    const fields = {
        module: 'compaction',
        data: {
            collectorEventsDeleted: summary.collectorEventsDeleted,
            observerStatusDeleted: summary.observerStatusDeleted,
            hourlyRollupsDeleted: summary.hourlyRollupsDeleted,
            dailyRollupsDeleted: summary.dailyRollupsDeleted,
        },
    };
    if (active) {
        ctx.logger.info(fields, 'ops prune complete');
    } else {
        ctx.logger.debug(fields, 'ops prune complete');
    }
}
