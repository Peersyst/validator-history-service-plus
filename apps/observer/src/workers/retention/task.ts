import { Result } from '@vhs-plus/domain';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';

/** Tagged retention-store failure surfaced by the retention worker. */
export type RetentionStoreError = Error & { readonly _tag: string };

/** Per-table delete count from one prune pass. Mirrors the Postgres outcome structurally. */
export interface RetentionOutcome {
    readonly label: string;
    readonly deleted: number;
    readonly keptForever: boolean;
}

/**
 * Retention windows in days. `retention` is shared by the flat ops and operational tables. Node coverage
 * epochs and rollups keep independent windows so each history class can be tuned without changing another.
 */
export interface RetentionDays {
    readonly retention: number;
    readonly nodeCoverage: number;
    readonly nodePeerListing: number;
    readonly hourly: number;
    readonly daily: number;
}

/**
 * The narrow retention surface this worker drives. It mirrors the Postgres retention facade structurally,
 * so `store.retention` satisfies it without the worker depending on the concrete store. All retention
 * policy (which tables, which columns) lives in packages/postgres; this seam only passes the windows.
 */
export interface RetentionStore {
    pruneExpired(days: RetentionDays): Promise<Result<readonly RetentionOutcome[], RetentionStoreError>>;
}

export interface RetentionTaskDeps {
    readonly store: RetentionStore;
    readonly intervalMs: number;
    readonly days: RetentionDays;
}

/**
 * Time-based row retention: a bounded, batched delete over the declarative policy list. It runs on its
 * own daily cadence, separate from the five-minute compaction worker, because trimming rows by age is a
 * different job from evicting whole partitions and the two share no state.
 */
export function createRetentionTask(deps: RetentionTaskDeps): ScheduledTask {
    return {
        name: 'retention',
        intervalMs: deps.intervalMs,
        // A restart or downtime leaves a delete backlog (rows crossed the window while down); the first
        // tick clears it. Every delete is idempotent and batched, so running it on start is safe.
        runOnStart: true,
        run: (ctx) => runRetention(deps, ctx),
    };
}

async function runRetention(deps: RetentionTaskDeps, ctx: TaskContext): Promise<void> {
    const result = await deps.store.pruneExpired(deps.days);
    if (Result.isError(result)) {
        ctx.logger.error({ module: 'retention', err: result.error }, 'retention prune failed');
        return;
    }
    // One structured line keyed by table name, so adding a table to the policy list needs no log change.
    const deletedByTable: Record<string, number> = {};
    for (const outcome of result.value) {
        if (!outcome.keptForever) {
            deletedByTable[outcome.label] = outcome.deleted;
        }
    }
    const fields = { module: 'retention', data: deletedByTable };
    // Steady-state ticks delete little or nothing, so keep them at debug and reserve info for real work.
    if (Object.values(deletedByTable).some((deleted) => deleted > 0)) {
        ctx.logger.info(fields, 'retention prune complete');
    } else {
        ctx.logger.debug(fields, 'retention prune complete');
    }
}
