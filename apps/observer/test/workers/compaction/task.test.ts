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
    type ValidationCompactionStoreError,
    type ValidationCompactionSummary,
} from '../../../src/workers/compaction/validation.ts';

function storeError(message: string): ValidationCompactionStoreError & ProbeCompactionStoreError {
    // The workers only read it as an opaque cause for the error log, so a tagged Error is enough.
    return Object.assign(new Error(message), { _tag: 'PostgresOperationFailed' });
}

function validationSummary(
    overrides: Partial<{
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
        readonly kind: 'complete' | 'unl_coverage_required';
    }> = {},
): ValidationCompactionSummary {
    const counters = {
        hoursRecomputed: 0,
        daysRecomputed: 0,
        partitionsDropped: 0,
        partitionsSkippedOnLock: 0,
        excludedMissingLedgerIndexCount: 0,
        excludedMissingLedgerFirstIndex: null,
        excludedMissingLedgerLastIndex: null,
        excludedInitialUnlLedgerIndexCount: 0,
        excludedInitialUnlFirstIndex: null,
        excludedInitialUnlLastIndex: null,
        excludedInternalUnlLedgerIndexCount: 0,
        excludedInternalUnlFirstIndex: null,
        excludedInternalUnlLastIndex: null,
        ...overrides,
    };
    if (counters.kind === 'unl_coverage_required') {
        return { ...counters, kind: 'unl_coverage_required' };
    }
    return { ...counters, kind: 'complete' };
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
        | Result<ValidationCompactionSummary, ValidationCompactionStoreError>
        | readonly Result<ValidationCompactionSummary, ValidationCompactionStoreError>[],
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
        const recorded = validationRecorder(Result.ok(validationSummary()));
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        expect(task.name).toBe('validation-compaction');
        expect(task.intervalMs).toBe(config.intervalMs);
        expect(task.runOnStart).toBe(true);
    });

    it('calls only validation compaction with the configured values and logs activity', async () => {
        const recorded = validationRecorder(Result.ok(validationSummary({ hoursRecomputed: 3 })));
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
            expect.objectContaining({ level: 'info', message: 'validation compaction complete' }),
        ]);
    });

    it('warns and emits one grouped event for missing live ledger branches', async () => {
        const firstExcluded = ledgerIndex(100);
        const recorded = validationRecorder(
            Result.ok(
                validationSummary({
                    excludedMissingLedgerIndexCount: 7,
                    excludedMissingLedgerFirstIndex: firstExcluded,
                    excludedMissingLedgerLastIndex: ledgerIndex(110),
                }),
            ),
        );
        const logs = recordingLogger();
        const facts: Fact[] = [];
        const task = createValidationCompactionTask({
            ...validationTaskDeps(recorded.store),
            writer: { enqueue: (fact: Fact) => facts.push(fact) },
            now: () => new Date('2026-07-14T12:00:00.000Z'),
        });

        await task.run(makeCtx(task.name, logs.logger));

        expect(logs.logs).toContainEqual(
            expect.objectContaining({
                level: 'warn',
                message: 'validation compaction excluded ledger indexes',
                fields: expect.objectContaining({
                    data: expect.objectContaining({
                        reason: 'missing_ledger_branch',
                        count: 7,
                        firstLedgerIndex: 100,
                        lastLedgerIndex: 110,
                    }),
                }),
            }),
        );
        expect(facts).toEqual([
            {
                factType: FactType.collectorEvent,
                payload: {
                    observedAt: new Date('2026-07-14T12:00:00.000Z'),
                    kind: 'validation_compaction_indexes_excluded',
                    subject: 'validation',
                    ledgerIndex: firstExcluded,
                    reason: 'missing_ledger_branch',
                    count: 7,
                },
            },
        ]);
    });

    it('emits distinct diagnostics for every exclusion reason', async () => {
        const recorded = validationRecorder(
            Result.ok(
                validationSummary({
                    excludedMissingLedgerIndexCount: 2,
                    excludedMissingLedgerFirstIndex: ledgerIndex(100),
                    excludedMissingLedgerLastIndex: ledgerIndex(101),
                    excludedInitialUnlLedgerIndexCount: 3,
                    excludedInitialUnlFirstIndex: ledgerIndex(200),
                    excludedInitialUnlLastIndex: ledgerIndex(202),
                    excludedInternalUnlLedgerIndexCount: 2,
                    excludedInternalUnlFirstIndex: ledgerIndex(300),
                    excludedInternalUnlLastIndex: ledgerIndex(301),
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

    it('logs debug, not info, for an all-zero summary', async () => {
        const recorded = validationRecorder(Result.ok(validationSummary()));
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        await task.run(makeCtx(task.name, logs.logger));

        expect(logs.logs).toEqual([
            expect.objectContaining({ level: 'debug', message: 'validation compaction complete' }),
        ]);
    });

    it('logs the error without throwing when validation compaction fails', async () => {
        const recorded = validationRecorder(Result.err(storeError('compaction blew up')));
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        await expect(task.run(makeCtx(task.name, logs.logger))).resolves.toBeUndefined();

        expect(logs.logs).toEqual([
            expect.objectContaining({
                level: 'error',
                message: 'validation compaction failed',
                fields: expect.objectContaining({ module: 'compaction' }),
            }),
        ]);
    });

    it('warns when partitions were skipped on a reader lock', async () => {
        const recorded = validationRecorder(Result.ok(validationSummary({ partitionsSkippedOnLock: 2 })));
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        await task.run(makeCtx(task.name, logs.logger));

        expect(logs.logs).toContainEqual(
            expect.objectContaining({
                level: 'warn',
                message: 'validation compaction skipped partitions held by a reader lock',
                fields: expect.objectContaining({ data: { partitionsSkippedOnLock: 2 } }),
            }),
        );
    });

    it('warns when validation compaction requires UNL coverage', async () => {
        const recorded = validationRecorder(Result.ok(validationSummary({ kind: 'unl_coverage_required' })));
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        await task.run(makeCtx(task.name, logs.logger));

        expect(logs.logs).toContainEqual(
            expect.objectContaining({
                level: 'warn',
                message: 'validation compaction requires UNL coverage',
                fields: expect.objectContaining({ data: { kind: 'unl_coverage_required' } }),
            }),
        );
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
