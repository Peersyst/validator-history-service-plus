import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import {
    createCompactionTask,
    type CompactionStore,
    type CompactionStoreError,
    type CompactionSummary,
    type ProbeCompactionSummary,
    type PruneSummary,
} from '../../../src/workers/compaction/task.ts';

const ctxLoggerName = 'compaction';

function storeError(message: string): CompactionStoreError {
    // The worker only reads it as an opaque cause for the error log, so a tagged Error is enough.
    return Object.assign(new Error(message), { _tag: 'PostgresOperationFailed' });
}

function validationSummary(overrides: Partial<CompactionSummary> = {}): CompactionSummary {
    return {
        hoursRecomputed: 0,
        daysRecomputed: 0,
        partitionsDropped: 0,
        partitionsSkippedOnLock: 0,
        recomputeSkipped: true,
        ...overrides,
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

function pruneSummary(overrides: Partial<PruneSummary> = {}): PruneSummary {
    return {
        collectorEventsDeleted: 0,
        observerStatusDeleted: 0,
        hourlyRollupsDeleted: 0,
        dailyRollupsDeleted: 0,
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
    readonly validationCalls: Array<{ readonly hotWindowLedgers: number }>;
    readonly probeCalls: Array<{ readonly hotWindowMs: number }>;
    readonly pruneCalls: Array<{
        readonly opsRetentionDays: number;
        readonly hourlyRetentionDays: number;
        readonly dailyRetentionDays: number;
    }>;
}

function recorder(opts: {
    readonly validation: Result<CompactionSummary, CompactionStoreError>;
    readonly probe?: Result<ProbeCompactionSummary, CompactionStoreError>;
    readonly prune: Result<PruneSummary, CompactionStoreError>;
}): RecordedStore {
    const validationCalls: RecordedStore['validationCalls'] = [];
    const probeCalls: RecordedStore['probeCalls'] = [];
    const pruneCalls: RecordedStore['pruneCalls'] = [];
    return {
        validationCalls,
        probeCalls,
        pruneCalls,
        store: {
            runValidationCompaction: async (args) => {
                validationCalls.push(args);
                return opts.validation;
            },
            runProbeCompaction: async (args) => {
                probeCalls.push(args);
                return opts.probe ?? Result.ok(probeSummary());
            },
            pruneOps: async (args) => {
                pruneCalls.push(args);
                return opts.prune;
            },
        },
    };
}

const config = {
    intervalMs: 300000,
    hotWindowLedgers: 1024,
    probeHotWindowMs: 3600000,
    opsRetentionDays: 90,
    hourlyRetentionDays: 30,
    dailyRetentionDays: 0,
};

function taskDeps(store: CompactionStore) {
    return { store, ...config };
}

function makeCtx(logger: Logger) {
    return { task: ctxLoggerName, signal: new AbortController().signal, logger };
}

describe('createCompactionTask', () => {
    it('exposes the expected task shape', () => {
        const r = recorder({ validation: Result.ok(validationSummary()), prune: Result.ok(pruneSummary()) });
        const task = createCompactionTask(taskDeps(r.store));

        expect(task.name).toBe('compaction');
        expect(task.intervalMs).toBe(config.intervalMs);
        expect(task.runOnStart).toBe(true);
    });

    it('calls both facade methods once with the configured values and logs info on activity', async () => {
        const r = recorder({
            validation: Result.ok(validationSummary({ hoursRecomputed: 3, recomputeSkipped: false })),
            prune: Result.ok(pruneSummary({ collectorEventsDeleted: 5 })),
        });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(r.validationCalls).toEqual([{ hotWindowLedgers: config.hotWindowLedgers }]);
        expect(r.probeCalls).toEqual([{ hotWindowMs: config.probeHotWindowMs }]);
        expect(r.pruneCalls).toEqual([
            {
                opsRetentionDays: config.opsRetentionDays,
                hourlyRetentionDays: config.hourlyRetentionDays,
                dailyRetentionDays: config.dailyRetentionDays,
            },
        ]);
        expect(logs.logs).toEqual([
            expect.objectContaining({ level: 'info', message: 'validation compaction complete' }),
            expect.objectContaining({ level: 'debug', message: 'probe compaction complete' }),
            expect.objectContaining({ level: 'info', message: 'ops prune complete' }),
        ]);
    });

    it('logs debug, not info, for an all-zero or skipped summary', async () => {
        const r = recorder({ validation: Result.ok(validationSummary()), prune: Result.ok(pruneSummary()) });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(logs.logs).toEqual([
            expect.objectContaining({ level: 'debug', message: 'validation compaction complete' }),
            expect.objectContaining({ level: 'debug', message: 'probe compaction complete' }),
            expect.objectContaining({ level: 'debug', message: 'ops prune complete' }),
        ]);
        expect(logs.logs.some((log) => log.level === 'info')).toBe(false);
    });

    it('logs the error and still prunes when validation compaction fails', async () => {
        const r = recorder({
            validation: Result.err(storeError('compaction blew up')),
            prune: Result.ok(pruneSummary()),
        });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(r.probeCalls).toHaveLength(1); // a validation failure must not block probe compaction
        expect(r.pruneCalls).toHaveLength(1);
        expect(logs.logs).toEqual([
            expect.objectContaining({
                level: 'error',
                message: 'validation compaction failed',
                fields: expect.objectContaining({ module: 'compaction' }),
            }),
            expect.objectContaining({ level: 'debug', message: 'probe compaction complete' }),
            expect.objectContaining({ level: 'debug', message: 'ops prune complete' }),
        ]);
    });

    it('logs the error without throwing when the prune fails', async () => {
        const r = recorder({
            validation: Result.ok(validationSummary()),
            prune: Result.err(storeError('prune blew up')),
        });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await expect(task.run(makeCtx(logs.logger))).resolves.toBeUndefined();

        expect(logs.logs).toEqual([
            expect.objectContaining({ level: 'debug', message: 'validation compaction complete' }),
            expect.objectContaining({ level: 'debug', message: 'probe compaction complete' }),
            expect.objectContaining({
                level: 'error',
                message: 'ops prune failed',
                fields: expect.objectContaining({ module: 'compaction' }),
            }),
        ]);
    });

    it('logs the error and still prunes when probe compaction fails', async () => {
        const r = recorder({
            validation: Result.ok(validationSummary()),
            probe: Result.err(storeError('probe compaction blew up')),
            prune: Result.ok(pruneSummary()),
        });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(r.pruneCalls).toHaveLength(1); // a probe-compaction failure must not block the prune
        expect(logs.logs).toEqual([
            expect.objectContaining({ level: 'debug', message: 'validation compaction complete' }),
            expect.objectContaining({
                level: 'error',
                message: 'probe compaction failed',
                fields: expect.objectContaining({ module: 'compaction' }),
            }),
            expect.objectContaining({ level: 'debug', message: 'ops prune complete' }),
        ]);
    });

    it('skips probe compaction and the prune when a shutdown aborts the signal during compaction', async () => {
        const controller = new AbortController();
        const probeCalls: RecordedStore['probeCalls'] = [];
        const pruneCalls: RecordedStore['pruneCalls'] = [];
        const store: CompactionStore = {
            runValidationCompaction: async () => {
                // A shutdown lands mid-compaction; the worker must not start the later steps afterward.
                controller.abort();
                return Result.ok(validationSummary());
            },
            runProbeCompaction: async (args) => {
                probeCalls.push(args);
                return Result.ok(probeSummary());
            },
            pruneOps: async (args) => {
                pruneCalls.push(args);
                return Result.ok(pruneSummary());
            },
        };
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(store));

        await task.run({ task: ctxLoggerName, signal: controller.signal, logger: logs.logger });

        expect(probeCalls).toHaveLength(0);
        expect(pruneCalls).toHaveLength(0);
    });

    it('runs all three steps when the signal is not aborted', async () => {
        const r = recorder({ validation: Result.ok(validationSummary()), prune: Result.ok(pruneSummary()) });
        const logs = recordingLogger();
        const task = createCompactionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(r.validationCalls).toHaveLength(1);
        expect(r.probeCalls).toHaveLength(1);
        expect(r.pruneCalls).toHaveLength(1);
    });

    it('warns when partitions were skipped on a reader lock', async () => {
        const r = recorder({
            validation: Result.ok(validationSummary({ partitionsSkippedOnLock: 2 })),
            prune: Result.ok(pruneSummary()),
        });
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
});
