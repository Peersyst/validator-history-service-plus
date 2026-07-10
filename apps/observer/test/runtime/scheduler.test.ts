import { describe, it, expect, jest } from '@jest/globals';
import { Scheduler } from '../../src/runtime/scheduler.ts';
import { silentLogger } from '../support/logger.ts';

const flush = (): Promise<void> => new Promise<void>((resolve) => setImmediate(resolve));

describe('scheduler', () => {
    it('runs task on each tick', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const scheduler = new Scheduler({ logger: silentLogger });
            let count = 0;
            scheduler.register({ name: 't', intervalMs: 100, run: () => void count++ });
            await scheduler.start();
            jest.advanceTimersByTime(100);
            await flush();
            jest.advanceTimersByTime(100);
            await flush();
            expect(count).toBe(2);
            await scheduler.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('runOnStart fires immediately', async () => {
        const scheduler = new Scheduler({ logger: silentLogger });
        let count = 0;
        scheduler.register({ name: 't', intervalMs: 100000, runOnStart: true, run: () => void count++ });
        await scheduler.start();
        await flush();
        expect(count).toBe(1);
        await scheduler.stop();
    });

    it('passes task context into scheduled work', async () => {
        const logger = silentLogger;
        const scheduler = new Scheduler({ logger });
        let seenTask: string | undefined;
        let seenAborted: boolean | undefined;
        let seenLogger = false;

        scheduler.register({
            name: 'contextual',
            intervalMs: 100000,
            runOnStart: true,
            run: ({ task, signal, logger: taskLogger }) => {
                seenTask = task;
                seenAborted = signal.aborted;
                seenLogger = taskLogger === logger;
            },
        });
        await scheduler.start();
        await flush();

        expect(seenTask).toBe('contextual');
        expect(seenAborted).toBe(false);
        expect(seenLogger).toBe(true);
        await scheduler.stop();
    });

    it('aborts in-flight tasks on stop without logging cancellation as a task failure', async () => {
        let errors = 0;
        const cancellations: Array<{ readonly task: unknown; readonly errorTag: unknown; readonly message: string }> = [];
        const logger = {
            ...silentLogger,
            error: () => void errors++,
            debug: (fields: { readonly data?: Record<string, unknown> }, message: string) =>
                cancellations.push({ task: fields.data?.task, errorTag: fields.data?.errorTag, message }),
        };
        const scheduler = new Scheduler({ logger });
        let resolveAbort: () => void = () => undefined;
        const aborted = new Promise<void>((resolve) => {
            resolveAbort = resolve;
        });

        scheduler.register({
            name: 'cancellable',
            intervalMs: 100000,
            runOnStart: true,
            run: async ({ signal }) => {
                signal.addEventListener('abort', resolveAbort, { once: true });
                await aborted;
                throw new Error('cancelled by task dependency');
            },
        });

        await scheduler.start();
        await flush();
        await scheduler.stop();

        expect(errors).toBe(0);
        expect(cancellations).toEqual([
            { task: 'cancellable', errorTag: 'TaskCancelled', message: 'scheduled task cancelled' },
        ]);
    });

    it('isolates and logs task errors without crashing', async () => {
        let errors = 0;
        const logger = { ...silentLogger, error: () => void errors++ };
        const scheduler = new Scheduler({ logger });
        scheduler.register({
            name: 'boom',
            intervalMs: 100000,
            runOnStart: true,
            run: () => {
                throw new Error('fail');
            },
        });
        await scheduler.start();
        await flush();
        expect(errors).toBe(1);
        await scheduler.stop();
    });

    it('runs again after a synchronous task failure', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const scheduler = new Scheduler({ logger: silentLogger });
            let attempts = 0;
            scheduler.register({
                name: 'sync-failure',
                intervalMs: 100,
                run: () => {
                    attempts++;
                    throw new Error('fail');
                },
            });
            await scheduler.start();

            jest.advanceTimersByTime(100);
            await flush();
            jest.advanceTimersByTime(100);
            await flush();

            expect(attempts).toBe(2);
            await scheduler.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('runs again after an asynchronous task rejection', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const scheduler = new Scheduler({ logger: silentLogger });
            let attempts = 0;
            scheduler.register({
                name: 'async-failure',
                intervalMs: 100,
                run: async () => {
                    attempts++;
                    throw new Error('fail');
                },
            });
            await scheduler.start();

            jest.advanceTimersByTime(100);
            await flush();
            jest.advanceTimersByTime(100);
            await flush();

            expect(attempts).toBe(2);
            await scheduler.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('skips overlapping run while previous is in flight', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            let starts = 0;
            let release!: () => void;
            const gate = new Promise<void>((resolve) => {
                release = resolve;
            });
            const scheduler = new Scheduler({ logger: silentLogger });
            scheduler.register({
                name: 'slow',
                intervalMs: 100,
                run: async () => {
                    starts++;
                    await gate;
                },
            });
            await scheduler.start();
            jest.advanceTimersByTime(100);
            await flush();
            jest.advanceTimersByTime(100); // second tick while first still in flight
            await flush();
            expect(starts).toBe(1);
            release();
            await flush();
            await scheduler.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('stop awaits a long-running in-flight run that ignores the abort signal', async () => {
        const scheduler = new Scheduler({ logger: silentLogger });
        let completed = false;
        let release!: () => void;
        const gate = new Promise<void>((resolve) => {
            release = resolve;
        });
        // The task never listens to signal.abort, so aborting cannot end it: stop() must block on the
        // in-flight promise until the work resolves on its own.
        scheduler.register({
            name: 'stubborn',
            intervalMs: 100000,
            runOnStart: true,
            run: async () => {
                await gate;
                completed = true;
            },
        });

        await scheduler.start();
        await flush();

        let stopResolved = false;
        const stopPromise = scheduler.stop().then(() => {
            stopResolved = true;
        });
        await flush();
        // The run is still gated, so stop has not resolved yet.
        expect(stopResolved).toBe(false);
        expect(completed).toBe(false);

        release();
        await stopPromise;
        expect(completed).toBe(true);
        expect(stopResolved).toBe(true);
    });

    it('throws when a task is registered after start', async () => {
        const scheduler = new Scheduler({ logger: silentLogger });
        await scheduler.start();
        try {
            expect(() => scheduler.register({ name: 'late', intervalMs: 100, run: () => undefined })).toThrow(
                "scheduler task 'late' registered after start",
            );
        } finally {
            await scheduler.stop();
        }
    });

    it('throws when started twice without an intervening stop', async () => {
        const scheduler = new Scheduler({ logger: silentLogger });
        await scheduler.start();
        try {
            await expect(scheduler.start()).rejects.toThrow('scheduler started twice');
        } finally {
            await scheduler.stop();
        }
    });

    it('stop halts further runs', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const scheduler = new Scheduler({ logger: silentLogger });
            let count = 0;
            scheduler.register({ name: 't', intervalMs: 100, run: () => void count++ });
            await scheduler.start();
            jest.advanceTimersByTime(100);
            await flush();
            await scheduler.stop();
            jest.advanceTimersByTime(100);
            await flush();
            expect(count).toBe(1);
        } finally {
            jest.useRealTimers();
        }
    });
});
