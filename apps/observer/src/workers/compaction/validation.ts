import { Result, type LedgerIndex, type PublisherMasterPublicKey } from '@vhs-plus/domain';
import {
    makeValidationCompactionIndexesExcludedEvent,
    ValidationCompactionExclusionReason,
    type ValidationCompactionExclusionReason as ValidationCompactionExclusionReasonValue,
} from '@vhs-plus/facts';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import type { FactWriter } from '../../writer/writer.ts';

/** Tagged validation-compaction store failure surfaced by the worker. */
export type ValidationCompactionStoreError = Error & { readonly _tag: string };

interface ValidationCompactionDiagnostics {
    readonly excludedMissingLedgerIndexCount: number;
    readonly excludedMissingLedgerFirstIndex: LedgerIndex | null;
    readonly excludedMissingLedgerLastIndex: LedgerIndex | null;
    readonly excludedInitialUnlLedgerIndexCount: number;
    readonly excludedInitialUnlFirstIndex: LedgerIndex | null;
    readonly excludedInitialUnlLastIndex: LedgerIndex | null;
    readonly excludedInternalUnlLedgerIndexCount: number;
    readonly excludedInternalUnlFirstIndex: LedgerIndex | null;
    readonly excludedInternalUnlLastIndex: LedgerIndex | null;
    readonly cutoverSkippedLedgerIndexCount: number;
    readonly anomalousBelowCursorLedgerIndexCount: number;
    readonly anomalousBelowCursorFirstIndex: LedgerIndex | null;
    readonly anomalousBelowCursorLastIndex: LedgerIndex | null;
}

/** The bounded validation-compaction outcome this worker handles. Mirrors the Postgres step structurally. */
export type ValidationCompactionStep =
    | {
          readonly kind: 'progressed';
          readonly classifiedPartitionStart: number | null;
          readonly hoursFinalized: number;
          readonly partitionsDropped: number;
          readonly dropBlockedPartitionStart: number | null;
          readonly hasMore: boolean;
          readonly diagnostics: ValidationCompactionDiagnostics;
      }
    | { readonly kind: 'caught_up' }
    | { readonly kind: 'unl_coverage_required' };

/** The narrow validation-compaction surface this worker drives. */
export interface ValidationCompactionStore {
    runValidationCompaction(opts: {
        readonly hotWindowLedgers: number;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    }): Promise<Result<ValidationCompactionStep, ValidationCompactionStoreError>>;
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
        // A restart or downtime leaves a durable backlog. The first tick advances one bounded step immediately.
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
    logValidationCompactionStep(result.value, deps, ctx);
}

function logValidationCompactionStep(
    step: ValidationCompactionStep,
    deps: ValidationCompactionTaskDeps,
    ctx: TaskContext,
): void {
    if (step.kind === 'caught_up') {
        ctx.logger.debug({ module: 'compaction', data: { kind: step.kind } }, 'validation compaction caught up');
        return;
    }
    if (step.kind === 'unl_coverage_required') {
        ctx.logger.warn(
            { module: 'compaction', data: { kind: step.kind } },
            'validation compaction requires UNL coverage',
        );
        return;
    }

    ctx.logger.info(
        {
            module: 'compaction',
            data: {
                classifiedPartitionStart: step.classifiedPartitionStart,
                hoursFinalized: step.hoursFinalized,
                partitionsDropped: step.partitionsDropped,
                dropBlockedPartitionStart: step.dropBlockedPartitionStart,
                hasMore: step.hasMore,
            },
        },
        'validation compaction progressed',
    );
    if (step.dropBlockedPartitionStart !== null) {
        ctx.logger.warn(
            { module: 'compaction', data: { dropBlockedPartitionStart: step.dropBlockedPartitionStart } },
            'validation compaction partition drop blocked by a reader lock',
        );
    }

    const observedAt = deps.now();
    emitRangedExclusion(
        {
            reason: ValidationCompactionExclusionReason.missingLedgerBranch,
            count: step.diagnostics.excludedMissingLedgerIndexCount,
            firstLedgerIndex: step.diagnostics.excludedMissingLedgerFirstIndex,
            lastLedgerIndex: step.diagnostics.excludedMissingLedgerLastIndex,
        },
        observedAt,
        deps.writer,
        ctx,
    );
    emitRangedExclusion(
        {
            reason: ValidationCompactionExclusionReason.beforeInitialUnlEligibility,
            count: step.diagnostics.excludedInitialUnlLedgerIndexCount,
            firstLedgerIndex: step.diagnostics.excludedInitialUnlFirstIndex,
            lastLedgerIndex: step.diagnostics.excludedInitialUnlLastIndex,
        },
        observedAt,
        deps.writer,
        ctx,
    );
    emitRangedExclusion(
        {
            reason: ValidationCompactionExclusionReason.internalUnlEligibilityGap,
            count: step.diagnostics.excludedInternalUnlLedgerIndexCount,
            firstLedgerIndex: step.diagnostics.excludedInternalUnlFirstIndex,
            lastLedgerIndex: step.diagnostics.excludedInternalUnlLastIndex,
        },
        observedAt,
        deps.writer,
        ctx,
    );
    emitCutoverExclusion(step.diagnostics.cutoverSkippedLedgerIndexCount, observedAt, deps.writer, ctx);
    emitRangedExclusion(
        {
            reason: ValidationCompactionExclusionReason.anomalousBelowCursor,
            count: step.diagnostics.anomalousBelowCursorLedgerIndexCount,
            firstLedgerIndex: step.diagnostics.anomalousBelowCursorFirstIndex,
            lastLedgerIndex: step.diagnostics.anomalousBelowCursorLastIndex,
        },
        observedAt,
        deps.writer,
        ctx,
    );
}

function emitRangedExclusion(
    exclusion: {
        readonly reason: Exclude<
            ValidationCompactionExclusionReasonValue,
            typeof ValidationCompactionExclusionReason.cutoverBelowCursor
        >;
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

function emitCutoverExclusion(count: number, observedAt: Date, writer: FactWriter, ctx: TaskContext): void {
    if (count === 0) return;
    ctx.logger.debug(
        {
            module: 'compaction',
            data: { reason: ValidationCompactionExclusionReason.cutoverBelowCursor, count },
        },
        'validation compaction skipped cutover ledger indexes',
    );
    writer.enqueue(
        makeValidationCompactionIndexesExcludedEvent({
            observedAt,
            reason: ValidationCompactionExclusionReason.cutoverBelowCursor,
            count,
            firstExcludedLedgerIndex: null,
        }),
    );
}
