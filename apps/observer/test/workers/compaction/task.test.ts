import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import type { ObserverStoreError, OpsPruneSummary, ValidationCompactionSummary } from '@vhs-plus/postgres';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import { createCompactionTask, type CompactionStore } from '../../../src/workers/compaction/task.ts';

const ctxLoggerName = 'compaction';

function storeError(message: string): ObserverStoreError {
    // The worker only reads it as an opaque cause for the error log, so a tagged Error is enough.
    return Object.assign(new Error(message), { _tag: 'PostgresOperationFailed' }) as unknown as ObserverStoreError;
}

function validationSummary(overrides: Partial<ValidationCompactionSummary> = {}): ValidationCompactionSummary {
    return {
        hoursRecomputed: 0,
        daysRecomputed: 0,
        partitionsDropped: 0,
        partitionsSkippedOnLock: 0,
        recomputeSkipped: true,
        ...overrides,
    };
}

function pruneSummary(overrides: Partial<OpsPruneSummary> = {}): OpsPruneSummary {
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
    readonly pruneCalls: Array<{
        readonly opsRetentionDays: number;
        readonly hourlyRetentionDays: number;
        readonly dailyRetentionDays: number;
    }>;
}

function recorder(opts: {
    readonly validation: Result<ValidationCompactionSummary, ObserverStoreError>;
    readonly prune: Result<OpsPruneSummary, ObserverStoreError>;
}): RecordedStore {
    const validationCalls: RecordedStore['validationCalls'] = [];
    const pruneCalls: RecordedStore['pruneCalls'] = [];
    return {
        validationCalls,
        pruneCalls,
        store: {
            runValidationCompaction: async (args) => {
                validationCalls.push(args);
                return opts.validation;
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
        expect(r.pruneCalls).toEqual([
            {
                opsRetentionDays: config.opsRetentionDays,
                hourlyRetentionDays: config.hourlyRetentionDays,
                dailyRetentionDays: config.dailyRetentionDays,
            },
        ]);
        expect(logs.logs).toEqual([
            expect.objectContaining({ level: 'info', message: 'validation compaction complete' }),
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

        expect(r.pruneCalls).toHaveLength(1);
        expect(logs.logs).toEqual([
            expect.objectContaining({
                level: 'error',
                message: 'validation compaction failed',
                fields: expect.objectContaining({ module: 'compaction' }),
            }),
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
            expect.objectContaining({
                level: 'error',
                message: 'ops prune failed',
                fields: expect.objectContaining({ module: 'compaction' }),
            }),
        ]);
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
