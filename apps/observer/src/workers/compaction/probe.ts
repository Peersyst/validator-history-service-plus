import { Result } from '@vhs-plus/domain';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import { logMaintenanceOutcome } from '../maintenance-log.ts';

/** Tagged probe-compaction store failure surfaced by the worker. */
export type ProbeCompactionStoreError = Error & { readonly _tag: string };

/** The probe-compaction counters this worker logs. Mirrors the Postgres summary structurally. */
export interface ProbeCompactionSummary {
    readonly hoursRecomputed: number;
    readonly daysRecomputed: number;
    readonly partitionsDropped: number;
    readonly partitionsSkippedOnLock: number;
}

/** The narrow probe-compaction surface this worker drives. */
export interface ProbeCompactionStore {
    runProbeCompaction(opts: {
        readonly hotWindowMs: number;
    }): Promise<Result<ProbeCompactionSummary, ProbeCompactionStoreError>>;
}

/** Dependencies for the independently scheduled probe-compaction task. */
export interface ProbeCompactionTaskDeps {
    readonly store: ProbeCompactionStore;
    readonly intervalMs: number;
    readonly hotWindowMs: number;
}

/** Create the probe rollup and partition-compaction task. */
export function createProbeCompactionTask(deps: ProbeCompactionTaskDeps): ScheduledTask {
    return {
        name: 'probe-compaction',
        intervalMs: deps.intervalMs,
        // A restart or downtime leaves an aggregation and partition-drop backlog. The first tick clears it
        // immediately. The underlying work is idempotent, so running it on start is safe.
        runOnStart: true,
        run: (ctx) => runProbeCompaction(deps, ctx),
    };
}

async function runProbeCompaction(deps: ProbeCompactionTaskDeps, ctx: TaskContext): Promise<void> {
    const result = await deps.store.runProbeCompaction({ hotWindowMs: deps.hotWindowMs });
    if (Result.isError(result)) {
        ctx.logger.error(
            { module: 'compaction', err: result.error, data: { step: 'probe-compaction' } },
            'probe compaction failed',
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
        },
    };
    logMaintenanceOutcome(ctx.logger, active, fields, 'probe compaction complete');
    if (summary.partitionsSkippedOnLock > 0) {
        ctx.logger.warn(
            { module: 'compaction', data: { partitionsSkippedOnLock: summary.partitionsSkippedOnLock } },
            'probe compaction skipped partitions held by a reader lock',
        );
    }
}
