import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import {
    createRetentionTask,
    type RetentionDays,
    type RetentionOutcome,
    type RetentionStore,
    type RetentionStoreError,
} from '../../../src/workers/retention/task.ts';

const ctxTaskName = 'retention';

function storeError(message: string): RetentionStoreError {
    // The worker only reads it as an opaque cause for the error log, so a tagged Error is enough.
    return Object.assign(new Error(message), { _tag: 'PostgresOperationFailed' });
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
    readonly store: RetentionStore;
    readonly calls: RetentionDays[];
}

function recorder(result: Result<readonly RetentionOutcome[], RetentionStoreError>): RecordedStore {
    const calls: RetentionDays[] = [];
    return {
        calls,
        store: {
            pruneExpired: async (days) => {
                calls.push(days);
                return result;
            },
        },
    };
}

const windows: RetentionDays = { retention: 90, nodePeerListing: 90, hourly: 7, daily: 0 };

const config = { intervalMs: 86_400_000, days: windows };

function taskDeps(store: RetentionStore) {
    return { store, ...config };
}

function makeCtx(logger: Logger) {
    return { task: ctxTaskName, signal: new AbortController().signal, logger };
}

describe('createRetentionTask', () => {
    it('exposes the expected daily task shape', () => {
        const r = recorder(Result.ok([]));
        const task = createRetentionTask(taskDeps(r.store));

        expect(task.name).toBe('retention');
        expect(task.intervalMs).toBe(config.intervalMs);
        expect(task.runOnStart).toBe(true);
    });

    it('calls pruneExpired once with the configured windows and logs info with per-table counts on deletion', async () => {
        const r = recorder(
            Result.ok([
                { label: 'ledger_branch', deleted: 12, keptForever: false },
                { label: 'crawl_run', deleted: 0, keptForever: false },
                { label: 'validation_rollup_daily', deleted: 0, keptForever: true },
            ]),
        );
        const logs = recordingLogger();
        const task = createRetentionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(r.calls).toEqual([windows]);
        expect(logs.logs).toEqual([
            expect.objectContaining({
                level: 'info',
                message: 'retention prune complete',
                // keptForever tables are omitted from the log. The rest are keyed by table name.
                fields: { module: 'retention', data: { ledger_branch: 12, crawl_run: 0 } },
            }),
        ]);
    });

    it('logs debug when nothing was deleted', async () => {
        const r = recorder(
            Result.ok([
                { label: 'ledger_branch', deleted: 0, keptForever: false },
                { label: 'validation_rollup_daily', deleted: 0, keptForever: true },
            ]),
        );
        const logs = recordingLogger();
        const task = createRetentionTask(taskDeps(r.store));

        await task.run(makeCtx(logs.logger));

        expect(logs.logs).toEqual([expect.objectContaining({ level: 'debug', message: 'retention prune complete' })]);
        expect(logs.logs.some((log) => log.level === 'info')).toBe(false);
    });

    it('logs the error without throwing when the prune fails', async () => {
        const r = recorder(Result.err(storeError('prune blew up')));
        const logs = recordingLogger();
        const task = createRetentionTask(taskDeps(r.store));

        await expect(task.run(makeCtx(logs.logger))).resolves.toBeUndefined();

        expect(logs.logs).toEqual([
            expect.objectContaining({
                level: 'error',
                message: 'retention prune failed',
                fields: expect.objectContaining({ module: 'retention' }),
            }),
        ]);
    });
});
