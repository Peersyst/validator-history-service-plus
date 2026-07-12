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
    createCompactionTask,
    type CompactionStore,
    type CompactionStoreError,
    type CompactionSummary,
    type ProbeCompactionSummary,
} from '../../../src/workers/compaction/task.ts';
import type {
    LedgerBackfillResult,
    LedgerBackfillService,
    ParentEnrichmentSummary,
} from '../../../src/workers/ledger-backfill/service.ts';

const idleEnrichment: ParentEnrichmentSummary = { kind: 'idle', attempted: 0, filled: 0, cycleComplete: true };

const ctxLoggerName = 'compaction';

function storeError(message: string): CompactionStoreError {
    // The worker only reads it as an opaque cause for the error log, so a tagged Error is enough.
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
): CompactionSummary {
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

function backfillRequired(indexes: readonly LedgerIndex[]): CompactionSummary {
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
        hoursRolled: 0,
        daysRolled: 0,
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

interface RecordedStore {
    readonly store: CompactionStore;
    readonly validationCalls: Array<{
        readonly hotWindowLedgers: number;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    }>;
    readonly probeCalls: Array<{ readonly hotWindowMs: number }>;
}

function recorder(opts: {
    readonly validation:
        | Result<CompactionSummary, CompactionStoreError>
        | readonly Result<CompactionSummary, CompactionStoreError>[];
    readonly probe?: Result<ProbeCompactionSummary, CompactionStoreError>;
}): RecordedStore {
    const validationCalls: RecordedStore['validationCalls'] = [];
    const probeCalls: RecordedStore['probeCalls'] = [];
    let validationResultIndex = 0;
    return {
        validationCalls,
        probeCalls,
        store: {
            runValidationCompaction: async (args) => {
                validationCalls.push(args);
                if (!Array.isArray(opts.validation)) {
                    return opts.validation;
                }
                const result = opts.validation[validationResultIndex] ?? opts.validation.at(-1);
                validationResultIndex += 1;
                if (result === undefined) {
                    throw new Error('validation result sequence must not be empty');
                }
                return result;
            },
            runProbeCompaction: async (args) => {
                probeCalls.push(args);
                return opts.probe ?? Result.ok(probeSummary());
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

function taskDeps(
    store: CompactionStore,
    ledgerBackfill: LedgerBackfillService = fixedBackfill({
        kind: 'completed',
        indexesRequested: 0,
        branchesRecorded: 0,
    }),
) {
    return { store, ledgerBackfill, ...config };
}

function fixedBackfill(result: LedgerBackfillResult): LedgerBackfillService {
    return { backfillLedgerIndexes: async () => result, enrichMissingParentHashes: async () => idleEnrichment };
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
            enrichMissingParentHashes: async () => idleEnrichment,
        },
    };
}

function orderedBackfill(
    order: string[],
    opts: { readonly enrich?: () => Promise<ParentEnrichmentSummary> } = {},
): LedgerBackfillService {
    return {
        backfillLedgerIndexes: async () => ({ kind: 'completed', indexesRequested: 0, branchesRecorded: 0 }),
        enrichMissingParentHashes: async () => {
            order.push('enrichment');
            return opts.enrich ? opts.enrich() : idleEnrichment;
        },
    };
}

function makeCtx(logger: Logger) {
    return { task: ctxLoggerName, signal: new AbortController().signal, logger };
}

describe('createCompactionTask', () => {
    it('exposes the expected task shape', () => {
        const r = recorder({ validation: Result.ok(validationSummary()) });
        const task = createCompactionTask(taskDeps(r.store));

        expect(task.name).toBe('compaction');
        expect(task.intervalMs).toBe(config.intervalMs);
        expect(task.runOnStart).toBe(true);
    });

    it('calls both facade methods once with the configured values and logs info on activity', async () => {
        const r = recorder({
            validation: Result.ok(validationSummary({ hoursRecomputed: 3 })),
        });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(r.validationCalls).toEqual([
            {
                hotWindowLedgers: config.hotWindowLedgers,
                configuredPublisherMasterKeys: config.configuredPublisherMasterKeys,
            },
        ]);
        expect(r.probeCalls).toEqual([{ hotWindowMs: config.probeHotWindowMs }]);
        expect(logs.logs).toEqual([
            expect.objectContaining({ level: 'info', message: 'validation compaction complete' }),
            expect.objectContaining({ level: 'debug', message: 'probe compaction complete' }),
        ]);
    });

    it('logs debug, not info, for an all-zero or skipped summary', async () => {
        const r = recorder({ validation: Result.ok(validationSummary()) });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(logs.logs).toEqual([
            expect.objectContaining({ level: 'debug', message: 'validation compaction complete' }),
            expect.objectContaining({ level: 'debug', message: 'probe compaction complete' }),
        ]);
        expect(logs.logs.some((log) => log.level === 'info')).toBe(false);
    });

    it('logs the error and still runs probe compaction when validation compaction fails', async () => {
        const r = recorder({ validation: Result.err(storeError('compaction blew up')) });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(r.probeCalls).toHaveLength(1); // a validation failure must not block probe compaction
        expect(logs.logs).toEqual([
            expect.objectContaining({
                level: 'error',
                message: 'validation compaction failed',
                fields: expect.objectContaining({ module: 'compaction' }),
            }),
            expect.objectContaining({ level: 'debug', message: 'probe compaction complete' }),
        ]);
    });

    it('logs the error without throwing when probe compaction fails', async () => {
        const r = recorder({
            validation: Result.ok(validationSummary()),
            probe: Result.err(storeError('probe compaction blew up')),
        });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await expect(task.run(makeCtx(logs.logger))).resolves.toBeUndefined();

        expect(logs.logs).toEqual([
            expect.objectContaining({ level: 'debug', message: 'validation compaction complete' }),
            expect.objectContaining({
                level: 'error',
                message: 'probe compaction failed',
                fields: expect.objectContaining({ module: 'compaction' }),
            }),
        ]);
    });

    it('skips probe compaction when a shutdown aborts the signal during compaction', async () => {
        const controller = new AbortController();
        const probeCalls: RecordedStore['probeCalls'] = [];
        const store: CompactionStore = {
            runValidationCompaction: async () => {
                // A shutdown lands mid-compaction; the worker must not start the later step afterward.
                controller.abort();
                return Result.ok(validationSummary());
            },
            runProbeCompaction: async (args) => {
                probeCalls.push(args);
                return Result.ok(probeSummary());
            },
        };
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(store));

        await task.run({ task: ctxLoggerName, signal: controller.signal, logger: logs.logger });

        expect(probeCalls).toHaveLength(0);
    });

    it('runs both steps when the signal is not aborted', async () => {
        const r = recorder({ validation: Result.ok(validationSummary()) });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(r.validationCalls).toHaveLength(1);
        expect(r.probeCalls).toHaveLength(1);
    });

    it('warns when partitions were skipped on a reader lock', async () => {
        const r = recorder({ validation: Result.ok(validationSummary({ partitionsSkippedOnLock: 2 })) });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(logs.logs).toContainEqual(
            expect.objectContaining({
                level: 'warn',
                message: 'validation compaction skipped partitions held by a reader lock',
                fields: expect.objectContaining({ data: { partitionsSkippedOnLock: 2 } }),
            }),
        );
    });

    it('warns when drops are withheld without an enumerable lower coverage anchor', async () => {
        const r = recorder({ validation: Result.ok(validationSummary({ dropsWithheldNoCoverage: true })) });
        const logs = recordingLogger();

        await createCompactionTask(taskDeps(r.store)).run(makeCtx(logs.logger));

        expect(logs.logs).toContainEqual(
            expect.objectContaining({
                level: 'warn',
                message: 'validation compaction withheld partition drops without enumerable ledger coverage',
            }),
        );
    });

    it('backfills exact gaps once and retries compaction once after completion', async () => {
        const missing = [ledgerIndex(101), ledgerIndex(102)];
        const r = recorder({
            validation: [Result.ok(backfillRequired(missing)), Result.ok(validationSummary({ partitionsDropped: 1 }))],
        });
        const backfill = recordingBackfill({
            kind: 'completed',
            indexesRequested: 2,
            branchesRecorded: 2,
        });
        const logs = recordingLogger();
        const ctx = makeCtx(logs.logger);

        await createCompactionTask(taskDeps(r.store, backfill.service)).run(ctx);

        expect(backfill.calls).toEqual([{ indexes: missing, signal: ctx.signal }]);
        expect(r.validationCalls).toEqual([
            {
                hotWindowLedgers: config.hotWindowLedgers,
                configuredPublisherMasterKeys: config.configuredPublisherMasterKeys,
            },
            {
                hotWindowLedgers: config.hotWindowLedgers,
                configuredPublisherMasterKeys: config.configuredPublisherMasterKeys,
            },
        ]);
        expect(logs.logs).toContainEqual(
            expect.objectContaining({ level: 'info', message: 'validation compaction complete' }),
        );
    });

    it('does not retry compaction when ledger backfill is incomplete', async () => {
        const missing = [ledgerIndex(101), ledgerIndex(102)];
        const r = recorder({ validation: Result.ok(backfillRequired(missing)) });
        const backfill = recordingBackfill({
            kind: 'incomplete',
            indexesRequested: 2,
            branchesRecorded: 1,
            missingLedgerIndexCount: 1,
            missingLedgerIndexes: [missing[1] ?? ledgerIndex(102)],
        });
        const logs = recordingLogger();

        await createCompactionTask(taskDeps(r.store, backfill.service)).run(makeCtx(logs.logger));

        expect(backfill.calls).toHaveLength(1);
        expect(r.validationCalls).toHaveLength(1);
        expect(logs.logs).toContainEqual(
            expect.objectContaining({ level: 'warn', message: 'validation ledger backfill incomplete' }),
        );
    });

    it('does not retry compaction when ledger backfill aborts', async () => {
        const r = recorder({ validation: Result.ok(backfillRequired([ledgerIndex(101)])) });
        const backfill = recordingBackfill({ kind: 'aborted' });

        await createCompactionTask(taskDeps(r.store, backfill.service)).run(makeCtx(recordingLogger().logger));

        expect(backfill.calls).toHaveLength(1);
        expect(r.validationCalls).toHaveLength(1);
    });

    it('never starts a second backfill loop when the single retry still reports gaps', async () => {
        const missing = [ledgerIndex(101)];
        const r = recorder({
            validation: [Result.ok(backfillRequired(missing)), Result.ok(backfillRequired(missing))],
        });
        const backfill = recordingBackfill({
            kind: 'completed',
            indexesRequested: 1,
            branchesRecorded: 1,
        });
        const logs = recordingLogger();

        await createCompactionTask(taskDeps(r.store, backfill.service)).run(makeCtx(logs.logger));

        expect(backfill.calls).toHaveLength(1);
        expect(r.validationCalls).toHaveLength(2);
        expect(logs.logs).toContainEqual(
            expect.objectContaining({
                level: 'warn',
                message: 'validation compaction still requires ledger backfill after retry',
            }),
        );
    });

    it('runs parent enrichment before validation and probe compaction', async () => {
        const order: string[] = [];
        const store: CompactionStore = {
            runValidationCompaction: async () => {
                order.push('validation');
                return Result.ok(validationSummary());
            },
            runProbeCompaction: async () => {
                order.push('probe');
                return Result.ok(probeSummary());
            },
        };
        const backfill = orderedBackfill(order);

        await createCompactionTask(taskDeps(store, backfill)).run(makeCtx(recordingLogger().logger));

        expect(order).toEqual(['enrichment', 'validation', 'probe']);
    });

    it('continues validation and probe compaction when parent enrichment throws', async () => {
        const r = recorder({ validation: Result.ok(validationSummary()) });
        const logs = recordingLogger();
        const backfill = orderedBackfill([], {
            enrich: async () => {
                throw new Error('enrichment blew up');
            },
        });

        await createCompactionTask(taskDeps(r.store, backfill)).run(makeCtx(logs.logger));

        // A failed enrichment must not suppress validation or probe compaction.
        expect(r.validationCalls).toHaveLength(1);
        expect(r.probeCalls).toHaveLength(1);
        expect(logs.logs).toContainEqual(
            expect.objectContaining({ level: 'error', message: 'ledger parent enrichment failed' }),
        );
    });

    it('logs an info line when parent enrichment attempted work', async () => {
        const r = recorder({ validation: Result.ok(validationSummary()) });
        const logs = recordingLogger();
        const backfill: LedgerBackfillService = {
            backfillLedgerIndexes: async () => ({ kind: 'completed', indexesRequested: 0, branchesRecorded: 0 }),
            enrichMissingParentHashes: async () => ({
                kind: 'attempted',
                attempted: 4,
                filled: 3,
                cycleComplete: false,
            }),
        };

        await createCompactionTask(taskDeps(r.store, backfill)).run(makeCtx(logs.logger));

        expect(logs.logs).toContainEqual(
            expect.objectContaining({
                level: 'info',
                message: 'ledger parent enrichment complete',
                fields: expect.objectContaining({ data: expect.objectContaining({ attempted: 4, filled: 3 }) }),
            }),
        );
    });

    it('warns when validation compaction requires UNL coverage', async () => {
        const r = recorder({ validation: Result.ok(validationSummary({ kind: 'unl_coverage_required' })) });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(logs.logs).toContainEqual(
            expect.objectContaining({
                level: 'warn',
                message: 'validation compaction requires UNL coverage',
                fields: expect.objectContaining({ data: { kind: 'unl_coverage_required' } }),
            }),
        );
    });
});
