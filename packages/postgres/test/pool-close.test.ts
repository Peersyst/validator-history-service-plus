import { describe, expect, it } from '@jest/globals';
import { closePoolWithinShutdown } from '../src/store/pool-close.ts';

// Pure helper tests: no Postgres, no Docker. They prove the pool close never blocks past the shared
// shutdown deadline, while a normal close still settles fully and a late failure stays observed.

const flush = (): Promise<void> => new Promise<void>((resolve) => setImmediate(resolve));

function deferred<T>() {
    let resolve!: (value: T) => void;
    let reject!: (reason: unknown) => void;
    const promise = new Promise<T>((res, rej) => {
        resolve = res;
        reject = rej;
    });
    return { promise, resolve, reject };
}

function recordUnhandledRejections(): { readonly reasons: unknown[]; stop(): void } {
    const reasons: unknown[] = [];
    const onUnhandled = (reason: unknown): void => void reasons.push(reason);
    process.on('unhandledRejection', onUnhandled);
    return { reasons, stop: () => void process.off('unhandledRejection', onUnhandled) };
}

describe('closePoolWithinShutdown', () => {
    it('does not block past abort and observes a late pool.end failure', async () => {
        const capture = recordUnhandledRejections();
        try {
            const deadline = new AbortController();
            const closing = deferred<void>();
            let settled = false;
            const wait = closePoolWithinShutdown(closing.promise, deadline.signal).then(() => {
                settled = true;
            });

            await flush();
            // pool.end() has not returned, so the close is still pending.
            expect(settled).toBe(false);

            deadline.abort();
            await wait;
            // Released at the deadline instead of blocking on the unresponsive pool.end().
            expect(settled).toBe(true);

            // pool.end() rejects only now, after we stopped awaiting it: the observer must swallow it so
            // it never surfaces as an unhandled rejection while the watchdog winds the process down.
            closing.reject(new Error('pool never closed'));
            await flush();
            await flush();
            expect(capture.reasons).toEqual([]);
        } finally {
            capture.stop();
        }
    });

    it('resolves a full close that settles within budget', async () => {
        const deadline = new AbortController();
        await expect(closePoolWithinShutdown(Promise.resolve(), deadline.signal)).resolves.toBeUndefined();
        expect(deadline.signal.aborted).toBe(false);
    });

    it('propagates a pool.end failure that settles within budget', async () => {
        const deadline = new AbortController();
        await expect(closePoolWithinShutdown(Promise.reject(new Error('boom')), deadline.signal)).rejects.toThrow(
            'boom',
        );
    });

    it('awaits the full close unchanged when no shutdown signal is provided', async () => {
        await expect(closePoolWithinShutdown(Promise.resolve(), undefined)).resolves.toBeUndefined();
    });

    it('skips awaiting when the deadline already elapsed and still observes a late failure', async () => {
        const capture = recordUnhandledRejections();
        try {
            const deadline = new AbortController();
            deadline.abort();
            const closing = deferred<void>();

            await expect(closePoolWithinShutdown(closing.promise, deadline.signal)).resolves.toBeUndefined();

            closing.reject(new Error('late'));
            await flush();
            await flush();
            expect(capture.reasons).toEqual([]);
        } finally {
            capture.stop();
        }
    });
});
