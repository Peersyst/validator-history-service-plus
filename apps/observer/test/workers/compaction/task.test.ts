import { describe, expect, it } from '@jest/globals';
import {
    Result,
    parseLedgerIndex,
    parsePublisherMasterPublicKey,
    type LedgerIndex,
    type PublisherMasterPublicKey,
} from '@vhs-plus/domain';
import { FactType, type Fact } from '@vhs-plus/facts';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import {
    createProbeCompactionTask,
    type ProbeCompactionStore,
    type ProbeCompactionStoreError,
    type ProbeCompactionSummary,
} from '../../../src/workers/compaction/probe.ts';
import {
    createValidationCompactionTask,
    type ValidationCompactionStore,
    type ValidationCompactionStep,
    type ValidationCompactionStoreError,
} from '../../../src/workers/compaction/validation.ts';

function storeError(message: string): ValidationCompactionStoreError & ProbeCompactionStoreError {
    // The workers only read it as an opaque cause for the error log, so a tagged Error is enough.
    return Object.assign(new Error(message), { _tag: 'PostgresOperationFailed' });
}

type ProgressedValidationCompactionStep = Extract<ValidationCompactionStep, { readonly kind: 'progressed' }>;

function validationDiagnostics(
    overrides: Partial<ProgressedValidationCompactionStep['diagnostics']> = {},
): ProgressedValidationCompactionStep['diagnostics'] {
    return {
        excludedMissingLedgerIndexCount: 0,
        excludedMissingLedgerFirstIndex: null,
        excludedMissingLedgerLastIndex: null,
        excludedInitialUnlLedgerIndexCount: 0,
        excludedInitialUnlFirstIndex: null,
        excludedInitialUnlLastIndex: null,
        excludedInternalUnlLedgerIndexCount: 0,
        excludedInternalUnlFirstIndex: null,
        excludedInternalUnlLastIndex: null,
        cutoverSkippedLedgerIndexCount: 0,
        anomalousBelowCursorLedgerIndexCount: 0,
        anomalousBelowCursorFirstIndex: null,
        anomalousBelowCursorLastIndex: null,
        ...overrides,
    };
}

function classifiedSummary(): Extract<
    ProgressedValidationCompactionStep['classification'],
    { readonly kind: 'classified' }
> {
    return {
        kind: 'classified',
        range: { start: 0, endExclusive: 512 },
        contributions: {
            rowCount: 0,
            distinctValidatorCount: 0,
            hourStart: null,
            hourEndExclusive: null,
        },
    };
}

function progressedValidationStep(
    overrides: Partial<Omit<ProgressedValidationCompactionStep, 'kind' | 'diagnostics'>> & {
        readonly diagnostics?: Partial<ProgressedValidationCompactionStep['diagnostics']>;
    },
): ProgressedValidationCompactionStep {
    const { diagnostics, ...stepOverrides } = overrides;
    return {
        kind: 'progressed',
        classification: { kind: 'none' },
        finalization: { kind: 'none' },
        retirement: { kind: 'none' },
        backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 0 },
        ...stepOverrides,
        diagnostics: validationDiagnostics(diagnostics),
    };
}

function ledgerIndex(value: number): LedgerIndex {
    const result = parseLedgerIndex(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function publisherMasterPublicKey(value: string): PublisherMasterPublicKey {
    const result = parsePublisherMasterPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function probeSummary(overrides: Partial<ProbeCompactionSummary> = {}): ProbeCompactionSummary {
    return {
        hoursRecomputed: 0,
        daysRecomputed: 0,
        partitionsDropped: 0,
        partitionsSkippedOnLock: 0,
        ...overrides,
    };
}

interface CapturedLog {
    readonly level: 'debug' | 'info' | 'warn' | 'error';
    readonly fields: ErrorLogFields;
    readonly message: string;
}

function recordingLogger(): { readonly logger: Logger; readonly logs: CapturedLog[] } {
    const logs: CapturedLog[] = [];
    const capture =
        (level: CapturedLog['level']) =>
        (fields: LogFields | ErrorLogFields, message: string): void => {
            logs.push({ level, fields, message });
        };
    return {
        logger: { debug: capture('debug'), info: capture('info'), warn: capture('warn'), error: capture('error') },
        logs,
    };
}

interface RecordedValidationStore {
    readonly store: ValidationCompactionStore;
    readonly calls: Array<{
        readonly hotWindowLedgers: number;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    }>;
}

function validationRecorder(
    results:
        | Result<ValidationCompactionStep, ValidationCompactionStoreError>
        | readonly Result<ValidationCompactionStep, ValidationCompactionStoreError>[],
): RecordedValidationStore {
    const calls: RecordedValidationStore['calls'] = [];
    let resultIndex = 0;
    return {
        calls,
        store: {
            runValidationCompaction: async (args) => {
                calls.push(args);
                if (!Array.isArray(results)) {
                    return results;
                }
                const result = results[resultIndex] ?? results.at(-1);
                resultIndex += 1;
                if (result === undefined) {
                    throw new Error('validation result sequence must not be empty');
                }
                return result;
            },
        },
    };
}

interface RecordedProbeStore {
    readonly store: ProbeCompactionStore;
    readonly calls: Array<{ readonly hotWindowMs: number }>;
}

function probeRecorder(result: Result<ProbeCompactionSummary, ProbeCompactionStoreError>): RecordedProbeStore {
    const calls: RecordedProbeStore['calls'] = [];
    return {
        calls,
        store: {
            runProbeCompaction: async (args) => {
                calls.push(args);
                return result;
            },
        },
    };
}

const config = {
    intervalMs: 300000,
    hotWindowLedgers: 1024,
    configuredPublisherMasterKeys: [
        publisherMasterPublicKey('ED' + '1'.repeat(64)),
        publisherMasterPublicKey('ED' + '2'.repeat(64)),
    ],
    probeHotWindowMs: 3600000,
};

function validationTaskDeps(store: ValidationCompactionStore) {
    return {
        store,
        writer: { enqueue: () => undefined },
        intervalMs: config.intervalMs,
        hotWindowLedgers: config.hotWindowLedgers,
        configuredPublisherMasterKeys: config.configuredPublisherMasterKeys,
        now: () => new Date('2026-07-14T12:00:00.000Z'),
    };
}

function makeCtx(task: string, logger: Logger) {
    return { task, signal: new AbortController().signal, logger };
}

describe('createValidationCompactionTask', () => {
    it('exposes an independent validation task shape', () => {
        const recorded = validationRecorder(Result.ok({ kind: 'caught_up' }));
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        expect(task.name).toBe('validation-compaction');
        expect(task.intervalMs).toBe(config.intervalMs);
        expect(task.runOnStart).toBe(true);
    });

    it('runs exactly one bounded step and logs each completed action with exact summaries', async () => {
        const firstStep = progressedValidationStep({
            classification: {
                kind: 'classified',
                range: { start: 512, endExclusive: 1024 },
                contributions: {
                    rowCount: 3,
                    distinctValidatorCount: 2,
                    hourStart: new Date('2026-07-14T09:00:00.000Z'),
                    hourEndExclusive: new Date('2026-07-14T11:00:00.000Z'),
                },
            },
            finalization: {
                kind: 'finalized',
                range: {
                    hourStart: new Date('2026-07-14T08:00:00.000Z'),
                    hourEndExclusive: new Date('2026-07-14T10:00:00.000Z'),
                },
                hourCount: 2,
                rollups: { rowCount: 4, distinctValidatorCount: 2 },
            },
            retirement: { kind: 'retired', range: { start: 0, endExclusive: 512 } },
            backlog: { classifiablePartitionCount: 1, retirementCandidateCount: 2 },
        });
        const recorded = validationRecorder(Result.ok(firstStep));
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        await task.run(makeCtx(task.name, logs.logger));

        expect(recorded.calls).toEqual([
            {
                hotWindowLedgers: config.hotWindowLedgers,
                configuredPublisherMasterKeys: config.configuredPublisherMasterKeys,
            },
        ]);
        expect(logs.logs).toEqual([
            {
                level: 'info',
                fields: {
                    module: 'compaction',
                    data: {
                        range: { start: 512, endExclusive: 1024 },
                        contributions: {
                            rowCount: 3,
                            distinctValidatorCount: 2,
                            hourStart: new Date('2026-07-14T09:00:00.000Z'),
                            hourEndExclusive: new Date('2026-07-14T11:00:00.000Z'),
                        },
                        backlog: { classifiablePartitionCount: 1, retirementCandidateCount: 2 },
                    },
                },
                message: 'validation partition classified',
            },
            {
                level: 'info',
                fields: {
                    module: 'compaction',
                    data: {
                        range: {
                            hourStart: new Date('2026-07-14T08:00:00.000Z'),
                            hourEndExclusive: new Date('2026-07-14T10:00:00.000Z'),
                        },
                        hourCount: 2,
                        rollups: { rowCount: 4, distinctValidatorCount: 2 },
                        backlog: { classifiablePartitionCount: 1, retirementCandidateCount: 2 },
                    },
                },
                message: 'validation hourly rollups finalized',
            },
            {
                level: 'info',
                fields: {
                    module: 'compaction',
                    data: {
                        range: { start: 0, endExclusive: 512 },
                        backlog: { classifiablePartitionCount: 1, retirementCandidateCount: 2 },
                    },
                },
                message: 'validation raw partition dropped',
            },
        ]);
    });

    it('logs pending contributions as a normal retirement deferral without hiding classification progress', async () => {
        const recorded = validationRecorder(
            Result.ok(
                progressedValidationStep({
                    classification: {
                        kind: 'classified',
                        range: { start: 1024, endExclusive: 1536 },
                        contributions: {
                            rowCount: 1,
                            distinctValidatorCount: 1,
                            hourStart: new Date('2026-07-14T11:00:00.000Z'),
                            hourEndExclusive: new Date('2026-07-14T12:00:00.000Z'),
                        },
                    },
                    retirement: {
                        kind: 'deferred',
                        range: { start: 512, endExclusive: 1024 },
                        reason: 'pending_contributions',
                        pending: {
                            rowCount: 2,
                            distinctValidatorCount: 1,
                            hourCount: 2,
                            hourStart: new Date('2026-07-14T10:00:00.000Z'),
                            hourEndExclusive: new Date('2026-07-14T12:00:00.000Z'),
                        },
                    },
                    backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 1 },
                }),
            ),
        );
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        await task.run(makeCtx(task.name, logs.logger));

        expect(logs.logs).toEqual([
            {
                level: 'info',
                fields: {
                    module: 'compaction',
                    data: {
                        range: { start: 1024, endExclusive: 1536 },
                        contributions: {
                            rowCount: 1,
                            distinctValidatorCount: 1,
                            hourStart: new Date('2026-07-14T11:00:00.000Z'),
                            hourEndExclusive: new Date('2026-07-14T12:00:00.000Z'),
                        },
                        backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 1 },
                    },
                },
                message: 'validation partition classified',
            },
            {
                level: 'info',
                fields: {
                    module: 'compaction',
                    data: {
                        range: { start: 512, endExclusive: 1024 },
                        reason: 'pending_contributions',
                        pending: {
                            rowCount: 2,
                            distinctValidatorCount: 1,
                            hourCount: 2,
                            hourStart: new Date('2026-07-14T10:00:00.000Z'),
                            hourEndExclusive: new Date('2026-07-14T12:00:00.000Z'),
                        },
                        backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 1 },
                    },
                },
                message: 'validation raw partition retirement deferred',
            },
        ]);
    });

    it('warns when raw retirement is deferred by the DROP lock timeout', async () => {
        const recorded = validationRecorder(
            Result.ok({
                kind: 'deferred',
                retirement: {
                    kind: 'deferred',
                    range: { start: 0, endExclusive: 512 },
                    reason: 'drop_lock_timeout',
                },
                backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 2 },
            }),
        );
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        await task.run(makeCtx(task.name, logs.logger));

        expect(logs.logs).toEqual([
            {
                level: 'warn',
                fields: {
                    module: 'compaction',
                    data: {
                        range: { start: 0, endExclusive: 512 },
                        reason: 'drop_lock_timeout',
                        backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 2 },
                    },
                },
                message: 'validation raw partition retirement deferred',
            },
        ]);
    });

    it('emits the existing missing-ledger and UNL diagnostics from a progressed step', async () => {
        const recorded = validationRecorder(
            Result.ok(
                progressedValidationStep({
                    classification: classifiedSummary(),
                    diagnostics: {
                        excludedMissingLedgerIndexCount: 2,
                        excludedMissingLedgerFirstIndex: ledgerIndex(100),
                        excludedMissingLedgerLastIndex: ledgerIndex(101),
                        excludedInitialUnlLedgerIndexCount: 3,
                        excludedInitialUnlFirstIndex: ledgerIndex(200),
                        excludedInitialUnlLastIndex: ledgerIndex(202),
                        excludedInternalUnlLedgerIndexCount: 2,
                        excludedInternalUnlFirstIndex: ledgerIndex(300),
                        excludedInternalUnlLastIndex: ledgerIndex(301),
                    },
                }),
            ),
        );
        const facts: Fact[] = [];
        const task = createValidationCompactionTask({
            ...validationTaskDeps(recorded.store),
            writer: { enqueue: (fact: Fact) => facts.push(fact) },
        });

        await task.run(makeCtx(task.name, recordingLogger().logger));

        expect(facts.map((fact) => fact.payload)).toEqual([
            expect.objectContaining({ reason: 'missing_ledger_branch', count: 2, ledgerIndex: 100 }),
            expect.objectContaining({ reason: 'before_initial_unl_eligibility', count: 3, ledgerIndex: 200 }),
            expect.objectContaining({ reason: 'internal_unl_eligibility_gap', count: 2, ledgerIndex: 300 }),
        ]);
    });

    it('preserves committed action logs and exclusion facts when retirement later fails', async () => {
        const retirementError = storeError('retirement failed');
        const firstExcluded = ledgerIndex(100);
        const facts: Fact[] = [];
        const recorded = validationRecorder(
            Result.ok({
                kind: 'partial_failure',
                classification: {
                    kind: 'classified',
                    range: { start: 0, endExclusive: 512 },
                    contributions: {
                        rowCount: 1,
                        distinctValidatorCount: 1,
                        hourStart: new Date('2026-07-14T11:00:00.000Z'),
                        hourEndExclusive: new Date('2026-07-14T12:00:00.000Z'),
                    },
                },
                finalization: { kind: 'none' },
                backlog: { kind: 'unavailable' },
                diagnostics: validationDiagnostics({
                    excludedMissingLedgerIndexCount: 1,
                    excludedMissingLedgerFirstIndex: firstExcluded,
                    excludedMissingLedgerLastIndex: firstExcluded,
                }),
                retirementError,
            }),
        );
        const logs = recordingLogger();
        const task = createValidationCompactionTask({
            ...validationTaskDeps(recorded.store),
            writer: { enqueue: (fact: Fact) => facts.push(fact) },
        });

        await task.run(makeCtx(task.name, logs.logger));

        expect(logs.logs).toContainEqual({
            level: 'info',
            fields: {
                module: 'compaction',
                data: {
                    range: { start: 0, endExclusive: 512 },
                    contributions: {
                        rowCount: 1,
                        distinctValidatorCount: 1,
                        hourStart: new Date('2026-07-14T11:00:00.000Z'),
                        hourEndExclusive: new Date('2026-07-14T12:00:00.000Z'),
                    },
                    backlog: { kind: 'unavailable' },
                },
            },
            message: 'validation partition classified',
        });
        expect(logs.logs).toContainEqual({
            level: 'error',
            fields: {
                module: 'compaction',
                err: retirementError,
                data: { step: 'validation-retirement', backlog: { kind: 'unavailable' } },
            },
            message: 'validation raw partition retirement failed after committed history work',
        });
        expect(facts).toEqual([
            {
                factType: FactType.collectorEvent,
                payload: {
                    observedAt: new Date('2026-07-14T12:00:00.000Z'),
                    kind: 'validation_compaction_indexes_excluded',
                    subject: 'validation',
                    ledgerIndex: firstExcluded,
                    reason: 'missing_ledger_branch',
                    count: 1,
                },
            },
        ]);
    });

    it('emits a count-only cutover diagnostic and does not warn', async () => {
        const recorded = validationRecorder(
            Result.ok(
                progressedValidationStep({
                    classification: classifiedSummary(),
                    diagnostics: { cutoverSkippedLedgerIndexCount: 5 },
                }),
            ),
        );
        const logs = recordingLogger();
        const facts: Fact[] = [];
        const task = createValidationCompactionTask({
            ...validationTaskDeps(recorded.store),
            writer: { enqueue: (fact: Fact) => facts.push(fact) },
        });

        await task.run(makeCtx(task.name, logs.logger));

        expect(logs.logs.filter((log) => log.level === 'warn')).toEqual([]);
        expect(logs.logs).toContainEqual({
            level: 'debug',
            fields: { module: 'compaction', data: { reason: 'cutover_below_cursor', count: 5 } },
            message: 'validation compaction skipped cutover ledger indexes',
        });
        expect(facts).toEqual([
            {
                factType: FactType.collectorEvent,
                payload: {
                    observedAt: new Date('2026-07-14T12:00:00.000Z'),
                    kind: 'validation_compaction_indexes_excluded',
                    subject: 'validation',
                    ledgerIndex: null,
                    reason: 'cutover_below_cursor',
                    count: 5,
                },
            },
        ]);
    });

    it('emits and warns on an anomalous below-cursor range', async () => {
        const firstExcluded = ledgerIndex(400);
        const lastExcluded = ledgerIndex(406);
        const recorded = validationRecorder(
            Result.ok(
                progressedValidationStep({
                    classification: classifiedSummary(),
                    diagnostics: {
                        anomalousBelowCursorLedgerIndexCount: 4,
                        anomalousBelowCursorFirstIndex: firstExcluded,
                        anomalousBelowCursorLastIndex: lastExcluded,
                    },
                }),
            ),
        );
        const logs = recordingLogger();
        const facts: Fact[] = [];
        const task = createValidationCompactionTask({
            ...validationTaskDeps(recorded.store),
            writer: { enqueue: (fact: Fact) => facts.push(fact) },
        });

        await task.run(makeCtx(task.name, logs.logger));

        expect(logs.logs).toContainEqual({
            level: 'warn',
            fields: {
                module: 'compaction',
                data: {
                    reason: 'anomalous_below_cursor',
                    count: 4,
                    firstLedgerIndex: firstExcluded,
                    lastLedgerIndex: lastExcluded,
                },
            },
            message: 'validation compaction excluded ledger indexes',
        });
        expect(facts).toEqual([
            {
                factType: FactType.collectorEvent,
                payload: {
                    observedAt: new Date('2026-07-14T12:00:00.000Z'),
                    kind: 'validation_compaction_indexes_excluded',
                    subject: 'validation',
                    ledgerIndex: firstExcluded,
                    reason: 'anomalous_below_cursor',
                    count: 4,
                },
            },
        ]);
    });

    it('logs caught-up steps at debug', async () => {
        const recorded = validationRecorder(Result.ok({ kind: 'caught_up' }));
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        await task.run(makeCtx(task.name, logs.logger));

        expect(recorded.calls).toHaveLength(1);
        expect(logs.logs).toEqual([
            {
                level: 'debug',
                fields: { module: 'compaction', data: { kind: 'caught_up' } },
                message: 'validation compaction caught up',
            },
        ]);
    });

    it('warns when validation compaction requires UNL coverage', async () => {
        const recorded = validationRecorder(Result.ok({ kind: 'unl_coverage_required' }));
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        await task.run(makeCtx(task.name, logs.logger));

        expect(recorded.calls).toHaveLength(1);
        expect(logs.logs).toEqual([
            {
                level: 'warn',
                fields: { module: 'compaction', data: { kind: 'unl_coverage_required' } },
                message: 'validation compaction requires UNL coverage',
            },
        ]);
    });

    it('logs the error without throwing when validation compaction fails', async () => {
        const recorded = validationRecorder(Result.err(storeError('compaction blew up')));
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        await expect(task.run(makeCtx(task.name, logs.logger))).resolves.toBeUndefined();

        expect(recorded.calls).toHaveLength(1);
        expect(logs.logs).toEqual([
            expect.objectContaining({
                level: 'error',
                message: 'validation compaction failed',
                fields: expect.objectContaining({ module: 'compaction' }),
            }),
        ]);
    });
});

describe('createProbeCompactionTask', () => {
    it('exposes an independent probe task shape', () => {
        const recorded = probeRecorder(Result.ok(probeSummary()));
        const task = createProbeCompactionTask({
            store: recorded.store,
            intervalMs: config.intervalMs,
            hotWindowMs: config.probeHotWindowMs,
        });

        expect(task.name).toBe('probe-compaction');
        expect(task.intervalMs).toBe(config.intervalMs);
        expect(task.runOnStart).toBe(true);
    });

    it('calls only probe compaction with the configured value and logs activity', async () => {
        const recorded = probeRecorder(Result.ok(probeSummary({ hoursRecomputed: 2 })));
        const logs = recordingLogger();
        const task = createProbeCompactionTask({
            store: recorded.store,
            intervalMs: config.intervalMs,
            hotWindowMs: config.probeHotWindowMs,
        });

        await task.run(makeCtx(task.name, logs.logger));

        expect(recorded.calls).toEqual([{ hotWindowMs: config.probeHotWindowMs }]);
        expect(logs.logs).toEqual([expect.objectContaining({ level: 'info', message: 'probe compaction complete' })]);
    });

    it('logs the error without throwing when probe compaction fails', async () => {
        const recorded = probeRecorder(Result.err(storeError('probe compaction blew up')));
        const logs = recordingLogger();
        const task = createProbeCompactionTask({
            store: recorded.store,
            intervalMs: config.intervalMs,
            hotWindowMs: config.probeHotWindowMs,
        });

        await expect(task.run(makeCtx(task.name, logs.logger))).resolves.toBeUndefined();

        expect(logs.logs).toEqual([
            expect.objectContaining({
                level: 'error',
                message: 'probe compaction failed',
                fields: expect.objectContaining({ module: 'compaction' }),
            }),
        ]);
    });

    it('warns when probe partitions were skipped on a reader lock', async () => {
        const recorded = probeRecorder(Result.ok(probeSummary({ partitionsSkippedOnLock: 2 })));
        const logs = recordingLogger();
        const task = createProbeCompactionTask({
            store: recorded.store,
            intervalMs: config.intervalMs,
            hotWindowMs: config.probeHotWindowMs,
        });

        await task.run(makeCtx(task.name, logs.logger));

        expect(logs.logs).toContainEqual(
            expect.objectContaining({
                level: 'warn',
                message: 'probe compaction skipped partitions held by a reader lock',
                fields: expect.objectContaining({ data: { partitionsSkippedOnLock: 2 } }),
            }),
        );
    });
});
