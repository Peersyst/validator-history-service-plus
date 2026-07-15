import { describe, it, expect, jest } from '@jest/globals';
import {
    awaitOwnedWorkWithinShutdown,
    PRODUCER_SHUTDOWN_SETTLE_CAP_MS,
    settleOrAbort,
} from '../../src/runtime/shutdown.ts';
import { silentLogger } from '../support/logger.ts';

const flush = (): Promise<void> => new Promise<void>((resolve) => setImmediate(resolve));

// The shared grace period is far larger than the producer cap. The tests model it as a signal that is
// never aborted for the cap-window cases, so proving release-before-abort proves the writer drain and
// datastore close that follow still receive the whole grace budget.
describe('awaitOwnedWorkWithinShutdown', () => {
    it('releases owned work at the local cap before the shared deadline aborts', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const sharedDeadline = new AbortController();
            const neverSettles = new Promise<void>(() => undefined);
            let released = false;
            const wait = awaitOwnedWorkWithinShutdown({
                tasks: [neverSettles],
                signal: sharedDeadline.signal,
                settleCapMs: PRODUCER_SHUTDOWN_SETTLE_CAP_MS,
                logger: silentLogger,
                module: 'test',
                message: 'never settles',
            }).then(() => {
                released = true;
            });

            jest.advanceTimersByTime(PRODUCER_SHUTDOWN_SETTLE_CAP_MS - 1);
            await flush();
            expect(released).toBe(false);

            jest.advanceTimersByTime(1);
            await flush();
            expect(released).toBe(true);
            // The shared deadline never fired: the full grace period remains for the writer drain and
            // the datastore close that stop after this producer in reverse teardown order.
            expect(sharedDeadline.signal.aborted).toBe(false);
            await wait;
        } finally {
            jest.useRealTimers();
        }
    });

    it('returns as soon as owned work settles, well within the cap', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const sharedDeadline = new AbortController();
            let released = false;
            const wait = awaitOwnedWorkWithinShutdown({
                tasks: [Promise.resolve()],
                signal: sharedDeadline.signal,
                settleCapMs: PRODUCER_SHUTDOWN_SETTLE_CAP_MS,
                logger: silentLogger,
                module: 'test',
                message: 'settles fast',
            }).then(() => {
                released = true;
            });

            await flush();
            expect(released).toBe(true);
            expect(sharedDeadline.signal.aborted).toBe(false);
            await wait;
        } finally {
            jest.useRealTimers();
        }
    });

    it('logs owned work that rejects after the cap instead of crashing late', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        const errors: string[] = [];
        const logger = { ...silentLogger, error: (_: unknown, message: string) => void errors.push(message) };
        try {
            let rejectLate: (cause: unknown) => void = () => undefined;
            const late = new Promise<void>((_, reject) => {
                rejectLate = reject;
            });
            let released = false;
            const wait = awaitOwnedWorkWithinShutdown({
                tasks: [late],
                signal: new AbortController().signal,
                settleCapMs: PRODUCER_SHUTDOWN_SETTLE_CAP_MS,
                logger,
                module: 'test',
                message: 'rejected after cap',
            }).then(() => {
                released = true;
            });

            jest.advanceTimersByTime(PRODUCER_SHUTDOWN_SETTLE_CAP_MS);
            await flush();
            expect(released).toBe(true);
            expect(errors).toEqual([]);

            // The detached task rejects only now, after the cap released the wait: its observer logs it.
            rejectLate(new Error('too late'));
            await flush();
            expect(errors).toEqual(['rejected after cap']);
            await wait;
        } finally {
            jest.useRealTimers();
        }
    });
});

describe('settleOrAbort', () => {
    it('resolves once the shared signal aborts even when nothing settles', async () => {
        const controller = new AbortController();
        const neverSettles = new Promise<void>(() => undefined);
        let resolved = false;
        const wait = settleOrAbort(neverSettles, controller.signal).then(() => {
            resolved = true;
        });

        await flush();
        expect(resolved).toBe(false);

        controller.abort();
        await wait;
        expect(resolved).toBe(true);
    });

    it('returns the settled promise unchanged when neither signal nor cap is given', () => {
        const settled = Promise.resolve();
        expect(settleOrAbort(settled, undefined)).toBe(settled);
    });
});
