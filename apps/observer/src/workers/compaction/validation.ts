import { Result, type LedgerIndex, type PublisherMasterPublicKey } from '@vhs-plus/domain';
import {
    makeValidationCompactionIndexesExcludedEvent,
    ValidationCompactionExclusionReason,
    type ValidationCompactionExclusionReason as ValidationCompactionExclusionReasonValue,
} from '@vhs-plus/facts';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import type { FactWriter } from '../../writer/writer.ts';
import { logMaintenanceOutcome } from '../maintenance-log.ts';

/** Tagged validation-compaction store failure surfaced by the worker. */
export type ValidationCompactionStoreError = Error & { readonly _tag: string };

interface ValidationCompactionCounters {
    readonly hoursRecomputed: number;
    readonly daysRecomputed: number;
    readonly partitionsDropped: number;
    readonly partitionsSkippedOnLock: number;
    readonly excludedMissingLedgerIndexCount: number;
    readonly excludedMissingLedgerFirstIndex: LedgerIndex | null;
    readonly excludedMissingLedgerLastIndex: LedgerIndex | null;
    readonly excludedInitialUnlLedgerIndexCount: number;
    readonly excludedInitialUnlFirstIndex: LedgerIndex | null;
    readonly excludedInitialUnlLastIndex: LedgerIndex | null;
    readonly excludedInternalUnlLedgerIndexCount: number;
    readonly excludedInternalUnlFirstIndex: LedgerIndex | null;
    readonly excludedInternalUnlLastIndex: LedgerIndex | null;
}

/** The validation-compaction outcome this worker handles. Mirrors the Postgres summary structurally. */
export type ValidationCompactionSummary =
    | (ValidationCompactionCounters & { readonly kind: 'complete' })
    | (ValidationCompactionCounters & { readonly kind: 'unl_coverage_required' });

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
    readonly writer: FactWriter;
    readonly intervalMs: number;
    readonly hotWindowLedgers: number;
    readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    readonly now: () => Date;
}

/** Create the validation rollup and partition-compaction task. */
export function createValidationCompactionTask(deps: ValidationCompactionTaskDeps): ScheduledTask {
    return {
        name: 'validation-compaction',
        intervalMs: deps.intervalMs,
        // A restart or downtime leaves an aggregation and partition-drop backlog. The first tick clears it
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
    logValidationCompactionSummary(result.value, deps, ctx);
}

function logValidationCompactionSummary(
    summary: ValidationCompactionSummary,
    deps: ValidationCompactionTaskDeps,
    ctx: TaskContext,
): void {
    const active =
        summary.hoursRecomputed > 0 ||
        summary.daysRecomputed > 0 ||
        summary.partitionsDropped > 0 ||
        summary.excludedMissingLedgerIndexCount > 0 ||
        summary.excludedInitialUnlLedgerIndexCount > 0 ||
        summary.excludedInternalUnlLedgerIndexCount > 0;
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
        ctx.logger.warn(
            { module: 'compaction', data: { partitionsSkippedOnLock: summary.partitionsSkippedOnLock } },
            'validation compaction skipped partitions held by a reader lock',
        );
    }
    if (summary.kind === 'unl_coverage_required') {
        ctx.logger.warn(
            { module: 'compaction', data: { kind: summary.kind } },
            'validation compaction requires UNL coverage',
        );
    }

    const observedAt = deps.now();
    emitExclusion(
        {
            reason: ValidationCompactionExclusionReason.missingLedgerBranch,
            count: summary.excludedMissingLedgerIndexCount,
            firstLedgerIndex: summary.excludedMissingLedgerFirstIndex,
            lastLedgerIndex: summary.excludedMissingLedgerLastIndex,
        },
        observedAt,
        deps.writer,
        ctx,
    );
    emitExclusion(
        {
            reason: ValidationCompactionExclusionReason.beforeInitialUnlEligibility,
            count: summary.excludedInitialUnlLedgerIndexCount,
            firstLedgerIndex: summary.excludedInitialUnlFirstIndex,
            lastLedgerIndex: summary.excludedInitialUnlLastIndex,
        },
        observedAt,
        deps.writer,
        ctx,
    );
    emitExclusion(
        {
            reason: ValidationCompactionExclusionReason.internalUnlEligibilityGap,
            count: summary.excludedInternalUnlLedgerIndexCount,
            firstLedgerIndex: summary.excludedInternalUnlFirstIndex,
            lastLedgerIndex: summary.excludedInternalUnlLastIndex,
        },
        observedAt,
        deps.writer,
        ctx,
    );
}

function emitExclusion(
    exclusion: {
        readonly reason: ValidationCompactionExclusionReasonValue;
        readonly count: number;
        readonly firstLedgerIndex: LedgerIndex | null;
        readonly lastLedgerIndex: LedgerIndex | null;
    },
    observedAt: Date,
    writer: FactWriter,
    ctx: TaskContext,
): void {
    if (exclusion.count === 0) return;
    if (exclusion.firstLedgerIndex === null || exclusion.lastLedgerIndex === null) {
        throw new Error('validation compaction exclusion count requires a ledger-index range');
    }
    ctx.logger.warn(
        {
            module: 'compaction',
            data: {
                reason: exclusion.reason,
                count: exclusion.count,
                firstLedgerIndex: exclusion.firstLedgerIndex,
                lastLedgerIndex: exclusion.lastLedgerIndex,
            },
        },
        'validation compaction excluded ledger indexes',
    );
    writer.enqueue(
        makeValidationCompactionIndexesExcludedEvent({
            observedAt,
            reason: exclusion.reason,
            count: exclusion.count,
            firstExcludedLedgerIndex: exclusion.firstLedgerIndex,
        }),
    );
}
