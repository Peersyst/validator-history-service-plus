import { Result, type LedgerIndex, type PublisherMasterPublicKey } from '@vhs-plus/domain';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import type { LedgerBackfillService } from '../ledger-backfill/service.ts';

/** Tagged compaction-store failure surfaced by the compaction worker. */
export type CompactionStoreError = Error & { readonly _tag: string };

interface CompactionCounters {
    readonly hoursRecomputed: number;
    readonly daysRecomputed: number;
    readonly partitionsDropped: number;
    readonly partitionsSkippedOnLock: number;
    readonly dropsWithheldNoCoverage: boolean;
}

/** The validation-compaction outcome this worker handles. Mirrors the Postgres summary structurally. */
export type CompactionSummary =
    | (CompactionCounters & { readonly kind: 'complete' })
    | (CompactionCounters & { readonly kind: 'unl_coverage_required' })
    | (CompactionCounters & {
          readonly kind: 'ledger_backfill_required';
          readonly missingLedgerIndexCount: number;
          readonly missingLedgerIndexes: readonly LedgerIndex[];
      });

/** The probe-compaction counters this worker logs. Mirrors the Postgres summary structurally. */
export interface ProbeCompactionSummary {
    readonly hoursRolled: number;
    readonly daysRolled: number;
    readonly partitionsDropped: number;
    readonly partitionsSkippedOnLock: number;
}

/**
 * The narrow compaction surface this worker drives: partition drops and rollup aggregation. It mirrors
 * the Postgres compaction facade structurally, so `store.compaction` satisfies it without the worker
 * depending on the concrete store. Row-level retention is a separate concern; see workers/retention.
 */
export interface CompactionStore {
    runValidationCompaction(opts: {
        readonly hotWindowLedgers: number;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    }): Promise<Result<CompactionSummary, CompactionStoreError>>;
    runProbeCompaction(opts: {
        readonly hotWindowMs: number;
    }): Promise<Result<ProbeCompactionSummary, CompactionStoreError>>;
}

export interface CompactionTaskDeps {
    readonly store: CompactionStore;
    readonly ledgerBackfill: LedgerBackfillService;
    readonly intervalMs: number;
    readonly hotWindowLedgers: number;
    readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    readonly probeHotWindowMs: number;
}

export function createCompactionTask(deps: CompactionTaskDeps): ScheduledTask {
    return {
        name: 'compaction',
        intervalMs: deps.intervalMs,
        // A restart or downtime leaves an aggregation and partition-drop backlog; the first tick clears it
        // immediately. The underlying work is idempotent, so running it on start is safe.
        runOnStart: true,
        run: (ctx) => runCompaction(deps, ctx),
    };
}

async function runCompaction(deps: CompactionTaskDeps, ctx: TaskContext): Promise<void> {
    // Parent enrichment runs first but is fenced by its own try/catch so a failed or slow enrichment
    // never suppresses validation compaction, probe compaction, or the raw-partition deletion policy.
    await runParentEnrichment(deps, ctx);
    if (ctx.signal.aborted) {
        return;
    }
    // The two steps are independent: each catches and logs its own failure and never blocks the next, so
    // a validation-compaction failure cannot starve probe compaction. The next tick retries.
    await runValidationCompaction(deps, ctx);
    // A shutdown between the steps skips the rest so the scheduler stops promptly. Every step is
    // idempotent and the runOnStart tick clears any backlog on next boot, so skipping is safe.
    if (ctx.signal.aborted) {
        return;
    }
    await runProbeCompaction(deps, ctx);
}

async function runParentEnrichment(deps: CompactionTaskDeps, ctx: TaskContext): Promise<void> {
    try {
        const summary = await deps.ledgerBackfill.enrichMissingParentHashes(ctx.signal);
        // Steady-state ticks attempt nothing, so stay silent then and reserve a log for real activity.
        // The service already logs its own load failures and per-source rejections.
        if (summary.attempted > 0) {
            ctx.logger.info(
                {
                    module: 'compaction',
                    data: {
                        kind: summary.kind,
                        attempted: summary.attempted,
                        filled: summary.filled,
                        cycleComplete: summary.cycleComplete,
                    },
                },
                'ledger parent enrichment complete',
            );
        }
    } catch (error: unknown) {
        // Swallow so the rest of the compaction tick proceeds. Parent enrichment is best-effort and
        // must never gate validation rollups, probe compaction, or raw partition deletion.
        ctx.logger.error(
            { module: 'compaction', err: error, data: { step: 'parent-enrichment' } },
            'ledger parent enrichment failed',
        );
    }
}

async function runValidationCompaction(deps: CompactionTaskDeps, ctx: TaskContext): Promise<void> {
    const result = await deps.store.runValidationCompaction({
        hotWindowLedgers: deps.hotWindowLedgers,
        configuredPublisherMasterKeys: deps.configuredPublisherMasterKeys,
    });
    if (Result.isError(result)) {
        ctx.logger.error(
            { module: 'compaction', err: result.error, data: { step: 'validation-compaction' } },
            'validation compaction failed',
        );
        return;
    }
    if (result.value.kind !== 'ledger_backfill_required') {
        logValidationCompactionSummary(result.value, ctx);
        return;
    }

    const required = result.value;
    ctx.logger.warn(
        {
            module: 'compaction',
            data: {
                kind: required.kind,
                missingLedgerIndexCount: required.missingLedgerIndexCount,
                reportedLedgerIndexCount: required.missingLedgerIndexes.length,
            },
        },
        'validation compaction requires ledger backfill',
    );
    const backfill = await deps.ledgerBackfill.backfillLedgerIndexes(required.missingLedgerIndexes, ctx.signal);
    if (backfill.kind === 'aborted') {
        ctx.logger.debug({ module: 'compaction', data: { kind: backfill.kind } }, 'validation ledger backfill aborted');
        return;
    }
    if (backfill.kind === 'incomplete') {
        ctx.logger.warn(
            {
                module: 'compaction',
                data: {
                    kind: backfill.kind,
                    missingLedgerIndexCount: backfill.missingLedgerIndexCount,
                    reportedLedgerIndexCount: backfill.missingLedgerIndexes.length,
                },
            },
            'validation ledger backfill incomplete',
        );
        return;
    }
    if (ctx.signal.aborted) {
        return;
    }

    const retry = await deps.store.runValidationCompaction({
        hotWindowLedgers: deps.hotWindowLedgers,
        configuredPublisherMasterKeys: deps.configuredPublisherMasterKeys,
    });
    if (Result.isError(retry)) {
        ctx.logger.error(
            { module: 'compaction', err: retry.error, data: { step: 'validation-compaction-retry' } },
            'validation compaction retry failed',
        );
        return;
    }
    logValidationCompactionSummary(retry.value, ctx);
}

function logValidationCompactionSummary(summary: CompactionSummary, ctx: TaskContext): void {
    if (summary.kind === 'ledger_backfill_required') {
        ctx.logger.warn(
            {
                module: 'compaction',
                data: {
                    kind: summary.kind,
                    missingLedgerIndexCount: summary.missingLedgerIndexCount,
                    reportedLedgerIndexCount: summary.missingLedgerIndexes.length,
                },
            },
            'validation compaction still requires ledger backfill after retry',
        );
        return;
    }
    const active = summary.hoursRecomputed > 0 || summary.daysRecomputed > 0 || summary.partitionsDropped > 0;
    const fields = {
        module: 'compaction',
        data: {
            kind: summary.kind,
            hoursRecomputed: summary.hoursRecomputed,
            daysRecomputed: summary.daysRecomputed,
            partitionsDropped: summary.partitionsDropped,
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
    if (summary.dropsWithheldNoCoverage) {
        ctx.logger.warn(
            { module: 'compaction', data: { dropsWithheldNoCoverage: true } },
            'validation compaction withheld partition drops without enumerable ledger coverage',
        );
    }
    if (summary.kind === 'unl_coverage_required') {
        ctx.logger.warn(
            { module: 'compaction', data: { kind: summary.kind } },
            'validation compaction requires UNL coverage',
        );
    }
}

async function runProbeCompaction(deps: CompactionTaskDeps, ctx: TaskContext): Promise<void> {
    const result = await deps.store.runProbeCompaction({ hotWindowMs: deps.probeHotWindowMs });
    if (Result.isError(result)) {
        ctx.logger.error(
            { module: 'compaction', err: result.error, data: { step: 'probe-compaction' } },
            'probe compaction failed',
        );
        return;
    }
    const summary = result.value;
    const active = summary.hoursRolled > 0 || summary.daysRolled > 0 || summary.partitionsDropped > 0;
    const fields = {
        module: 'compaction',
        data: {
            hoursRolled: summary.hoursRolled,
            daysRolled: summary.daysRolled,
            partitionsDropped: summary.partitionsDropped,
        },
    };
    if (active) {
        ctx.logger.info(fields, 'probe compaction complete');
    } else {
        ctx.logger.debug(fields, 'probe compaction complete');
    }
    if (summary.partitionsSkippedOnLock > 0) {
        ctx.logger.warn(
            { module: 'compaction', data: { partitionsSkippedOnLock: summary.partitionsSkippedOnLock } },
            'probe compaction skipped partitions held by a reader lock',
        );
    }
}
