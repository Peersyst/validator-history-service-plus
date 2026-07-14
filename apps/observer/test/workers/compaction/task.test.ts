import { describe, expect, it } from '@jest/globals';
import {
    Result,
    parseLedgerIndex,
    parsePublisherMasterPublicKey,
    type LedgerIndex,
    type PublisherMasterPublicKey,
} from '@vhs-plus/domain';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import {
    createProbeCompactionTask,
    type ProbeCompactionStore,
    type ProbeCompactionStoreError,
    type ProbeCompactionSummary,
} from '../../../src/workers/compaction/probe-task.ts';
import {
    createValidationCompactionTask,
    type ValidationCompactionStore,
    type ValidationCompactionStoreError,
    type ValidationCompactionSummary,
} from '../../../src/workers/compaction/validation-task.ts';
import type { LedgerBackfillResult, LedgerBackfillService } from '../../../src/workers/ledger-backfill/service.ts';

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
        readonly dropsWithheldNoCoverage: boolean;
        readonly kind: 'complete' | 'unl_coverage_required';
    }> = {},
): ValidationCompactionSummary {
    const counters = {
        hoursRecomputed: 0,
        daysRecomputed: 0,
        partitionsDropped: 0,
        partitionsSkippedOnLock: 0,
        dropsWithheldNoCoverage: false,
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

function backfillRequired(indexes: readonly LedgerIndex[]): ValidationCompactionSummary {
    return {
        kind: 'ledger_backfill_required',
        missingLedgerIndexCount: indexes.length,
        missingLedgerIndexes: indexes,
        hoursRecomputed: 0,
        daysRecomputed: 0,
        partitionsDropped: 0,
        partitionsSkippedOnLock: 0,
        dropsWithheldNoCoverage: false,
    };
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

function validationTaskDeps(
    store: ValidationCompactionStore,
    ledgerBackfill: LedgerBackfillService = fixedBackfill({
        kind: 'completed',
        indexesRequested: 0,
        branchesRecorded: 0,
    }),
) {
    return {
        store,
        ledgerBackfill,
        intervalMs: config.intervalMs,
        hotWindowLedgers: config.hotWindowLedgers,
        configuredPublisherMasterKeys: config.configuredPublisherMasterKeys,
    };
}

function fixedBackfill(result: LedgerBackfillResult): LedgerBackfillService {
    return { backfillLedgerIndexes: async () => result };
}

function recordingBackfill(result: LedgerBackfillResult): {
    readonly service: LedgerBackfillService;
    readonly calls: Array<{ readonly indexes: readonly LedgerIndex[]; readonly signal: AbortSignal }>;
} {
    const calls: Array<{ readonly indexes: readonly LedgerIndex[]; readonly signal: AbortSignal }> = [];
    return {
        calls,
        service: {
            backfillLedgerIndexes: async (indexes, signal) => {
                calls.push({ indexes, signal });
                return result;
            },
        },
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

    it('warns when drops are withheld without an enumerable lower coverage anchor', async () => {
        const recorded = validationRecorder(Result.ok(validationSummary({ dropsWithheldNoCoverage: true })));
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store));

        await task.run(makeCtx(task.name, logs.logger));

        expect(logs.logs).toContainEqual(
            expect.objectContaining({
                level: 'warn',
                message: 'validation compaction withheld partition drops without enumerable ledger coverage',
            }),
        );
    });

    it('backfills exact gaps once and retries compaction once after completion', async () => {
        const missing = [ledgerIndex(101), ledgerIndex(102)];
        const recorded = validationRecorder([
            Result.ok(backfillRequired(missing)),
            Result.ok(validationSummary({ partitionsDropped: 1 })),
        ]);
        const backfill = recordingBackfill({
            kind: 'completed',
            indexesRequested: 2,
            branchesRecorded: 2,
        });
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store, backfill.service));
        const ctx = makeCtx(task.name, logs.logger);

        await task.run(ctx);

        expect(backfill.calls).toEqual([{ indexes: missing, signal: ctx.signal }]);
        expect(recorded.calls).toHaveLength(2);
        expect(logs.logs).toContainEqual(
            expect.objectContaining({ level: 'info', message: 'validation compaction complete' }),
        );
    });

    it('does not retry compaction when ledger backfill is incomplete', async () => {
        const missing = [ledgerIndex(101), ledgerIndex(102)];
        const recorded = validationRecorder(Result.ok(backfillRequired(missing)));
        const backfill = recordingBackfill({
            kind: 'incomplete',
            indexesRequested: 2,
            branchesRecorded: 1,
            missingLedgerIndexCount: 1,
            missingLedgerIndexes: [missing[1] ?? ledgerIndex(102)],
        });
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store, backfill.service));

        await task.run(makeCtx(task.name, logs.logger));

        expect(backfill.calls).toHaveLength(1);
        expect(recorded.calls).toHaveLength(1);
        expect(logs.logs).toContainEqual(
            expect.objectContaining({ level: 'warn', message: 'validation ledger backfill incomplete' }),
        );
    });

    it('does not retry compaction when ledger backfill aborts', async () => {
        const recorded = validationRecorder(Result.ok(backfillRequired([ledgerIndex(101)])));
        const backfill = recordingBackfill({ kind: 'aborted' });
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store, backfill.service));

        await task.run(makeCtx(task.name, recordingLogger().logger));

        expect(backfill.calls).toHaveLength(1);
        expect(recorded.calls).toHaveLength(1);
    });

    it('never starts a second backfill loop when the single retry still reports gaps', async () => {
        const missing = [ledgerIndex(101)];
        const recorded = validationRecorder([
            Result.ok(backfillRequired(missing)),
            Result.ok(backfillRequired(missing)),
        ]);
        const backfill = recordingBackfill({
            kind: 'completed',
            indexesRequested: 1,
            branchesRecorded: 1,
        });
        const logs = recordingLogger();
        const task = createValidationCompactionTask(validationTaskDeps(recorded.store, backfill.service));

        await task.run(makeCtx(task.name, logs.logger));

        expect(backfill.calls).toHaveLength(1);
        expect(recorded.calls).toHaveLength(2);
        expect(logs.logs).toContainEqual(
            expect.objectContaining({
                level: 'warn',
                message: 'validation compaction still requires ledger backfill after retry',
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
