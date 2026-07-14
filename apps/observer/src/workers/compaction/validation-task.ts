import { Result, type LedgerIndex, type PublisherMasterPublicKey } from '@vhs-plus/domain';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import type { LedgerBackfillService } from '../ledger-backfill/service.ts';
import { logMaintenanceOutcome } from '../maintenance-log.ts';

/** Tagged validation-compaction store failure surfaced by the worker. */
export type ValidationCompactionStoreError = Error & { readonly _tag: string };

interface ValidationCompactionCounters {
    readonly hoursRecomputed: number;
    readonly daysRecomputed: number;
    readonly partitionsDropped: number;
    readonly partitionsSkippedOnLock: number;
    readonly dropsWithheldNoCoverage: boolean;
}

/** The validation-compaction outcome this worker handles. Mirrors the Postgres summary structurally. */
export type ValidationCompactionSummary =
    | (ValidationCompactionCounters & { readonly kind: 'complete' })
    | (ValidationCompactionCounters & { readonly kind: 'unl_coverage_required' })
    | (ValidationCompactionCounters & {
          readonly kind: 'ledger_backfill_required';
          readonly missingLedgerIndexCount: number;
          readonly missingLedgerIndexes: readonly LedgerIndex[];
      });

/** The narrow validation-compaction surface this worker drives. */
export interface ValidationCompactionStore {
    runValidationCompaction(opts: {
        readonly hotWindowLedgers: number;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    }): Promise<Result<ValidationCompactionSummary, ValidationCompactionStoreError>>;
}

/** Dependencies for the independently scheduled validation-compaction task. */
export interface ValidationCompactionTaskDeps {
    readonly store: ValidationCompactionStore;
    readonly ledgerBackfill: LedgerBackfillService;
    readonly intervalMs: number;
    readonly hotWindowLedgers: number;
    readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
}

/** Create the validation rollup and partition-compaction task. */
export function createValidationCompactionTask(deps: ValidationCompactionTaskDeps): ScheduledTask {
    return {
        name: 'validation-compaction',
        intervalMs: deps.intervalMs,
        // A restart or downtime leaves an aggregation and partition-drop backlog; the first tick clears it
        // immediately. The underlying work is idempotent, so running it on start is safe.
        runOnStart: true,
        run: (ctx) => runValidationCompaction(deps, ctx),
    };
}

async function runValidationCompaction(deps: ValidationCompactionTaskDeps, ctx: TaskContext): Promise<void> {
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

function logValidationCompactionSummary(summary: ValidationCompactionSummary, ctx: TaskContext): void {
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
    logMaintenanceOutcome(ctx.logger, active, fields, 'validation compaction complete');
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
