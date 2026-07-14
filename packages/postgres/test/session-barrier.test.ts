import { afterEach, describe, expect, it, jest } from '@jest/globals';
import { parseNodeConnectionSessionId, Result, type NodeConnectionSessionClose } from '@vhs-plus/domain';
import { runOpenConnectionSessionWorkflow, SessionOpenBarrier } from '../src/store/session-barrier.ts';
import type { OpenedNodeConnectionSession } from '../src/repositories/node-connection-sessions.ts';

// Pure barrier + workflow tests: no Postgres, no Docker. They prove the ownership boundary between a
// late session-open workflow and pool shutdown, which is otherwise racy to reproduce against a real
// pool: the pool cannot end while a workflow can still insert a row or close the one it inserted, and
// once the pool seals, no query is issued against it.

function sessionId(value: number) {
    const result = parseNodeConnectionSessionId(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function openedSession(id: number): OpenedNodeConnectionSession {
    return { sessionId: sessionId(id), supersededSessionId: null };
}

function deferred<T>() {
    let resolve!: (value: T) => void;
    let reject!: (reason: unknown) => void;
    const promise = new Promise<T>((res, rej) => {
        resolve = res;
        reject = rej;
    });
    return { promise, resolve, reject };
}

const flush = (): Promise<void> => new Promise<void>((resolve) => setImmediate(resolve));

const abortedSignal = (): AbortSignal => {
    const controller = new AbortController();
    controller.abort();
    return controller.signal;
};

const fixedNow = (): Date => new Date('2026-07-13T00:00:00.000Z');

afterEach(() => {
    jest.restoreAllMocks();
    jest.useRealTimers();
});

describe('SessionOpenBarrier', () => {
    it('drains only after every in-flight workflow releases, then seals', async () => {
        const barrier = new SessionOpenBarrier();
        const first = barrier.enter();
        const second = barrier.enter();
        expect(first).not.toBeNull();
        expect(second).not.toBeNull();

        let drained = false;
        const draining = barrier.drainAndSeal(undefined).then(() => {
            drained = true;
        });

        await flush();
        expect(drained).toBe(false); // two slots outstanding

        first?.();
        await flush();
        expect(drained).toBe(false); // one slot still outstanding

        second?.();
        await draining;
        expect(drained).toBe(true);
        expect(barrier.sealed).toBe(true);
        expect(barrier.enter()).toBeNull(); // sealed: no new workflow starts
    });

    it('drains immediately when the shutdown signal is already aborted, sealing while a slot is held', async () => {
        const barrier = new SessionOpenBarrier();
        const release = barrier.enter();
        expect(release).not.toBeNull();

        await barrier.drainAndSeal(abortedSignal());

        expect(barrier.sealed).toBe(true); // gave up on the outstanding slot at the deadline
        release?.(); // releasing afterward is a safe no-op
    });

    it('refuses an enter attempt during the microtask gap of an empty drain', async () => {
        const barrier = new SessionOpenBarrier();
        // No in-flight workflow: the drain resolves on an already-resolved promise, so the seal only
        // lands a microtask later. The drain has begun synchronously, though, so a new workflow trying
        // to slip in during that gap must already be refused rather than left to query an ending pool.
        const draining = barrier.drainAndSeal(undefined);
        expect(barrier.enter()).toBeNull();
        expect(barrier.sealed).toBe(false); // draining, but the seal has not landed yet

        await draining;
        expect(barrier.sealed).toBe(true);
        expect(barrier.enter()).toBeNull();
    });
});

describe('runOpenConnectionSessionWorkflow', () => {
    it('returns the opened session unchanged when the caller did not abort', async () => {
        const barrier = new SessionOpenBarrier();
        let closed = false;
        const outcome = await runOpenConnectionSessionWorkflow({
            barrier,
            signal: undefined,
            now: fixedNow,
            abortCloseReason: 'close',
            open: () => Promise.resolve(openedSession(1)),
            close: async () => {
                closed = true;
            },
        });

        expect(outcome).toEqual({ sessionId: sessionId(1), supersededSessionId: null, closedOnAbort: false });
        expect(closed).toBe(false);
        // The slot released, so a following pool drain does not wait.
        await barrier.drainAndSeal(undefined);
        expect(barrier.sealed).toBe(true);
    });

    it('closes the row it inserted when the caller already aborted, as one workflow', async () => {
        const barrier = new SessionOpenBarrier();
        const closes: NodeConnectionSessionClose[] = [];
        const outcome = await runOpenConnectionSessionWorkflow({
            barrier,
            signal: abortedSignal(),
            now: fixedNow,
            abortCloseReason: 'close',
            open: () => Promise.resolve(openedSession(7)),
            close: async (close) => {
                closes.push(close);
            },
        });

        expect(outcome.closedOnAbort).toBe(true);
        expect(closes).toEqual([{ sessionId: sessionId(7), closedAt: fixedNow(), reason: 'close', closeCode: null }]);
    });

    it('closes the inserted row before pool shutdown is allowed to complete', async () => {
        const barrier = new SessionOpenBarrier();
        const openGate = deferred<OpenedNodeConnectionSession>();
        const events: string[] = [];

        // The attempt was aborted by the supervisor before pool shutdown, and its open is still in flight.
        const workflow = runOpenConnectionSessionWorkflow({
            barrier,
            signal: abortedSignal(),
            now: fixedNow,
            abortCloseReason: 'close',
            open: () => openGate.promise,
            close: async () => {
                events.push('close');
            },
        });

        // Pool shutdown starts draining with grace remaining (no deadline abort).
        const draining = barrier.drainAndSeal(undefined).then(() => {
            events.push('sealed');
        });
        await flush();
        expect(events).toEqual([]); // the drain is holding the pool open for the in-flight workflow

        openGate.resolve(openedSession(1));
        const outcome = await workflow;
        await draining;

        expect(outcome.closedOnAbort).toBe(true);
        // The compensating close ran before the barrier sealed: the row is closed before pool.end().
        expect(events).toEqual(['close', 'sealed']);
        expect(barrier.sealed).toBe(true);
    });

    it('skips the compensating query when the deadline seals the pool before the open resolves', async () => {
        const barrier = new SessionOpenBarrier();
        const openGate = deferred<OpenedNodeConnectionSession>();
        let closed = false;

        const workflow = runOpenConnectionSessionWorkflow({
            barrier,
            signal: abortedSignal(),
            now: fixedNow,
            abortCloseReason: 'close',
            open: () => openGate.promise,
            close: async () => {
                closed = true;
            },
        });

        // Pool shutdown drains under the shared deadline, which elapses before the open resolves.
        const deadline = new AbortController();
        const draining = barrier.drainAndSeal(deadline.signal);
        await flush();
        deadline.abort();
        await draining;
        expect(barrier.sealed).toBe(true);

        // The open lands after the seal: no query is issued against the ending pool.
        openGate.resolve(openedSession(1));
        const outcome = await workflow;
        expect(outcome.closedOnAbort).toBe(true);
        expect(closed).toBe(false);
    });

    it('refuses to open once the barrier is sealed, without touching the pool', async () => {
        const barrier = new SessionOpenBarrier();
        await barrier.drainAndSeal(undefined);

        let opened = false;
        await expect(
            runOpenConnectionSessionWorkflow({
                barrier,
                signal: undefined,
                now: fixedNow,
                abortCloseReason: 'close',
                open: async () => {
                    opened = true;
                    return openedSession(1);
                },
                close: async () => {},
            }),
        ).rejects.toThrow(/closing/);
        expect(opened).toBe(false);
    });

    it('propagates a failed compensating close and still releases the slot', async () => {
        const barrier = new SessionOpenBarrier();

        await expect(
            runOpenConnectionSessionWorkflow({
                barrier,
                signal: abortedSignal(),
                now: fixedNow,
                abortCloseReason: 'close',
                open: () => Promise.resolve(openedSession(1)),
                close: async () => {
                    throw new Error('compensating close failed');
                },
            }),
        ).rejects.toThrow('compensating close failed');

        // The slot released despite the throw, so pool shutdown is not blocked by a failed compensation.
        let drained = false;
        await barrier.drainAndSeal(undefined).then(() => {
            drained = true;
        });
        expect(drained).toBe(true);
    });

    it('uses the default unrefed retry timer and retries when its delay completes', async () => {
        jest.useFakeTimers();
        const timeout = jest.spyOn(globalThis, 'setTimeout');
        const barrier = new SessionOpenBarrier();
        let attempts = 0;

        const workflow = runOpenConnectionSessionWorkflow({
            barrier,
            signal: abortedSignal(),
            now: fixedNow,
            abortCloseReason: 'close',
            open: () => Promise.resolve(openedSession(2)),
            close: async () => {
                attempts += 1;
                if (attempts === 1) {
                    throw new Error('transient close failure');
                }
            },
            compensationRetry: { attempts: 2, delayMs: 1000 },
        });
        await Promise.resolve();
        await Promise.resolve();

        expect(attempts).toBe(1);
        const retryTimer = timeout.mock.results.find((result) => result.type === 'return')?.value;
        expect(retryTimer?.hasRef()).toBe(false);
        expect(jest.getTimerCount()).toBe(1);

        await jest.advanceTimersByTimeAsync(999);
        expect(attempts).toBe(1);
        await jest.advanceTimersByTimeAsync(1);

        await expect(workflow).resolves.toEqual({
            sessionId: sessionId(2),
            supersededSessionId: null,
            closedOnAbort: true,
        });
        expect(attempts).toBe(2);
        expect(jest.getTimerCount()).toBe(0);
        await barrier.drainAndSeal(undefined);
    });

    it('wakes the default retry delay when the barrier seals and removes the pending timer', async () => {
        jest.useFakeTimers();
        const barrier = new SessionOpenBarrier();
        let attempts = 0;

        const workflow = runOpenConnectionSessionWorkflow({
            barrier,
            signal: abortedSignal(),
            now: fixedNow,
            abortCloseReason: 'close',
            open: () => Promise.resolve(openedSession(3)),
            close: async () => {
                attempts += 1;
                throw new Error('transient close failure');
            },
            compensationRetry: { attempts: 3, delayMs: 1000 },
        });
        await Promise.resolve();
        await Promise.resolve();

        expect(attempts).toBe(1);
        expect(jest.getTimerCount()).toBe(1);
        await barrier.drainAndSeal(abortedSignal());

        await expect(workflow).resolves.toEqual({
            sessionId: sessionId(3),
            supersededSessionId: null,
            closedOnAbort: true,
        });
        expect(attempts).toBe(1);
        expect(jest.getTimerCount()).toBe(0);
    });

    it('retries a transient compensating-close failure while the pool is open, then succeeds', async () => {
        const barrier = new SessionOpenBarrier();
        const sleeps: number[] = [];
        const closes: NodeConnectionSessionClose[] = [];
        let attempts = 0;

        const outcome = await runOpenConnectionSessionWorkflow({
            barrier,
            signal: abortedSignal(),
            now: fixedNow,
            abortCloseReason: 'close',
            open: () => Promise.resolve(openedSession(4)),
            close: async (close) => {
                attempts += 1;
                if (attempts === 1) {
                    throw new Error('transient close failure');
                }
                closes.push(close);
            },
            compensationRetry: {
                attempts: 3,
                delayMs: 1000,
                sleep: async (ms) => {
                    sleeps.push(ms);
                },
            },
        });

        expect(attempts).toBe(2); // first transient failure, bounded retry lands the close
        expect(sleeps).toEqual([1000]); // one inter-attempt delay before the successful retry
        expect(closes).toEqual([{ sessionId: sessionId(4), closedAt: fixedNow(), reason: 'close', closeCode: null }]);
        expect(outcome.closedOnAbort).toBe(true);

        // The slot released after the retry succeeded, so pool shutdown does not wait on it.
        await barrier.drainAndSeal(undefined);
        expect(barrier.sealed).toBe(true);
    });

    it('propagates the final error after exhausting bounded compensating-close retries, still releasing the slot', async () => {
        const barrier = new SessionOpenBarrier();
        const sleeps: number[] = [];
        let attempts = 0;

        await expect(
            runOpenConnectionSessionWorkflow({
                barrier,
                signal: abortedSignal(),
                now: fixedNow,
                abortCloseReason: 'close',
                open: () => Promise.resolve(openedSession(5)),
                close: async () => {
                    attempts += 1;
                    throw new Error(`close failure ${attempts}`);
                },
                compensationRetry: {
                    attempts: 3,
                    delayMs: 1000,
                    sleep: async (ms) => {
                        sleeps.push(ms);
                    },
                },
            }),
        ).rejects.toThrow('close failure 3');

        expect(attempts).toBe(3); // the full bounded budget was spent
        expect(sleeps).toEqual([1000, 1000]); // a delay between each of the three attempts, none after the last

        // The slot released despite the exhausted failure, so pool shutdown is not blocked.
        let drained = false;
        await barrier.drainAndSeal(undefined).then(() => {
            drained = true;
        });
        expect(drained).toBe(true);
    });

    it('stops retrying and issues no further query once the barrier seals mid-retry', async () => {
        const barrier = new SessionOpenBarrier();
        let attempts = 0;

        const outcome = await runOpenConnectionSessionWorkflow({
            barrier,
            signal: abortedSignal(),
            now: fixedNow,
            abortCloseReason: 'close',
            open: () => Promise.resolve(openedSession(6)),
            close: async () => {
                attempts += 1;
                throw new Error('transient close failure');
            },
            compensationRetry: {
                attempts: 5,
                delayMs: 1000,
                // The shutdown deadline elapses during the first inter-attempt delay: seal the barrier so
                // the next iteration must skip its query rather than dial an ending pool.
                sleep: async () => {
                    await barrier.drainAndSeal(abortedSignal());
                },
            },
        });

        expect(attempts).toBe(1); // sealed after the first failure: no second query issued
        expect(barrier.sealed).toBe(true);
        expect(outcome.closedOnAbort).toBe(true); // the row is left for the next reap-on-start
    });
});
