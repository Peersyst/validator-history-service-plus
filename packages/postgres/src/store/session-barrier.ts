import type { NodeConnectionCloseReason, NodeConnectionSessionClose } from '@vhs-plus/domain';
import type { OpenedNodeConnectionSession } from '../repositories/node-connection-sessions.ts';

/**
 * Ownership boundary between late stream session-open workflows and pool shutdown.
 *
 * A session open plus the abort-compensating close that may follow it is one workflow. Each running
 * workflow holds a slot, so pool shutdown drains outstanding slots before it ends the pool: the pool
 * cannot begin closing while a workflow can still insert a row or still needs to close the row it
 * inserted. Once the drain seals the barrier (because every slot released, or because the shared
 * shutdown deadline elapsed first), no new workflow starts and an in-flight workflow that only now
 * observes the abort skips its compensating write, so no query is ever issued after `pool.end()`.
 */
export class SessionOpenBarrier {
    // accepting: new workflows may enter. draining: pool shutdown began, no new workflow may enter, but
    // already-entered workflows still hold the pool open and may run their compensating close. sealed:
    // the drain returned (all slots released, or the deadline elapsed), pool.end() is imminent, and any
    // straggler must skip its compensating query. The transition to draining is synchronous, before any
    // await, so a workflow cannot slip in during the microtask gap of an empty drain.
    private state: 'accepting' | 'draining' | 'sealed' = 'accepting';
    private inFlight = 0;
    private readonly waiters = new Set<() => void>();
    // Aborts when the barrier seals, so a compensation retry waiting out its delay wakes and bails to
    // reap-on-start the instant pool.end() becomes imminent, instead of holding shutdown open.
    private readonly sealController = new AbortController();

    /** True once pool shutdown has sealed the barrier. A workflow past this point must not touch the pool. */
    get sealed(): boolean {
        return this.state === 'sealed';
    }

    /** Aborts when the barrier seals. A compensation retry uses it to stop waiting the instant the pool closes. */
    get sealSignal(): AbortSignal {
        return this.sealController.signal;
    }

    /**
     * Enter one session-open workflow. Returns a single-use release handle, or null once the drain has
     * begun: the caller must then refuse the workflow without touching the pool.
     */
    enter(): (() => void) | null {
        if (this.state !== 'accepting') {
            return null;
        }
        this.inFlight += 1;
        let released = false;
        return () => {
            if (released) {
                return;
            }
            released = true;
            this.inFlight -= 1;
            if (this.inFlight === 0) {
                this.wakeWaiters();
            }
        };
    }

    /**
     * Stop admitting new workflows synchronously, wait for every in-flight workflow to release (bounded
     * by the shared shutdown signal), then seal so any straggler skips its compensating write. Call
     * exactly once from pool shutdown, before `pool.end()`.
     */
    async drainAndSeal(signal?: AbortSignal): Promise<void> {
        // Refuse new entries before the first await. An empty drain returns an already-resolved promise,
        // so without this synchronous transition a new workflow could enter in the microtask gap before
        // the seal lands and then issue a query against the ending pool.
        if (this.state === 'accepting') {
            this.state = 'draining';
        }
        await this.drain(signal);
        this.state = 'sealed';
        this.sealController.abort();
    }

    private drain(signal: AbortSignal | undefined): Promise<void> {
        if (this.inFlight === 0 || signal?.aborted) {
            return Promise.resolve();
        }
        return new Promise<void>((resolve) => {
            const wake = (): void => {
                cleanup();
                resolve();
            };
            const cleanup = (): void => {
                this.waiters.delete(wake);
                signal?.removeEventListener('abort', wake);
            };
            this.waiters.add(wake);
            signal?.addEventListener('abort', wake, { once: true });
        });
    }

    private wakeWaiters(): void {
        const pending = [...this.waiters];
        this.waiters.clear();
        for (const wake of pending) {
            wake();
        }
    }
}

/** A session open that also records whether the workflow closed the row because the caller aborted. */
export interface OpenConnectionSessionOutcome extends OpenedNodeConnectionSession {
    /**
     * True when the workflow observed the caller's abort and either closed the row it inserted or, past
     * the pool seal, left it for the next reap-on-start. The caller must not activate or re-close the row.
     */
    readonly closedOnAbort: boolean;
}

/**
 * Bounded transient-retry policy for the abort-compensating close. Folding the compensation into the
 * barrier workflow moved it off the worker's own retry loop, so the same protection is reinstated here:
 * a transient DB blip must not leak an open row while the barrier still holds the pool open.
 */
export interface AbortCompensationRetryPolicy {
    /** Total close attempts, including the first. A value below 1 is treated as a single attempt. */
    readonly attempts: number;
    /** Delay between attempts. Interrupted early when the barrier seals. */
    readonly delayMs: number;
    /** Injectable sleep for deterministic tests. Defaults to an unref'd timer that wakes on the seal signal. */
    readonly sleep?: (ms: number, signal: AbortSignal) => Promise<void>;
}

/**
 * Open one session and, if the caller aborted before it could be used, close it as part of the same
 * barrier-held workflow. Folding the compensating close in here (instead of a detached retry in the
 * worker) is what lets pool shutdown drain the whole workflow: the pool stays alive until the row is
 * closed, and once the pool is sealed the compensating query is skipped rather than issued against an
 * ending pool.
 */
export async function runOpenConnectionSessionWorkflow(args: {
    readonly barrier: SessionOpenBarrier;
    readonly signal: AbortSignal | undefined;
    readonly now: () => Date;
    readonly abortCloseReason: NodeConnectionCloseReason;
    readonly open: () => Promise<OpenedNodeConnectionSession>;
    readonly close: (close: NodeConnectionSessionClose) => Promise<void>;
    readonly compensationRetry?: AbortCompensationRetryPolicy;
}): Promise<OpenConnectionSessionOutcome> {
    const release = args.barrier.enter();
    if (release === null) {
        // Pool shutdown already sealed the barrier: refuse without opening a row, so nothing needs
        // closing and no query touches the ending pool.
        throw new Error('stream session store is closing');
    }
    try {
        const opened = await args.open();
        if (args.signal?.aborted) {
            // The drain is holding the pool open for this slot, so the row we just inserted is closed now,
            // inside the same workflow, with the same bounded transient retry the worker used to own. Once
            // the barrier seals (the drain gave up at the shutdown deadline) the query is skipped and the
            // row is left for the next reap-on-start rather than issued against an ending pool.
            await runAbortCompensatingClose({
                barrier: args.barrier,
                close: args.close,
                sessionClose: {
                    sessionId: opened.sessionId,
                    closedAt: args.now(),
                    reason: args.abortCloseReason,
                    closeCode: null,
                },
                retry: args.compensationRetry,
            });
            return { ...opened, closedOnAbort: true };
        }
        return { ...opened, closedOnAbort: false };
    } finally {
        release();
    }
}

/**
 * Close the row an aborted open inserted, retrying transient failures a bounded number of times while
 * the barrier still holds the pool open. Never issues a query once the barrier is sealed. On genuine
 * exhaustion the final error is propagated so the caller observes it. The slot still releases either way.
 */
async function runAbortCompensatingClose(args: {
    readonly barrier: SessionOpenBarrier;
    readonly close: (close: NodeConnectionSessionClose) => Promise<void>;
    readonly sessionClose: NodeConnectionSessionClose;
    readonly retry: AbortCompensationRetryPolicy | undefined;
}): Promise<void> {
    const attempts = Math.max(1, args.retry?.attempts ?? 1);
    const delayMs = args.retry?.delayMs ?? 0;
    const sleep = args.retry?.sleep ?? sleepUntilAborted;
    let lastError: unknown;
    for (let attempt = 1; attempt <= attempts; attempt++) {
        if (args.barrier.sealed) {
            // Pool.end() is imminent: skip the query and leave the row for the next reap-on-start.
            return;
        }
        try {
            await args.close(args.sessionClose);
            return;
        } catch (error) {
            lastError = error;
            if (attempt < attempts && !args.barrier.sealed) {
                await sleep(delayMs, args.barrier.sealSignal);
            }
        }
    }
    // Every bounded attempt failed while the pool was still open: observe the final error by propagating
    // it. The workflow's finally still releases the slot, so shutdown is not blocked by the failure.
    throw lastError;
}

/**
 * Wait `ms`, resolving early if `signal` aborts (the barrier sealed). Unref'd so a compensation retry
 * never holds the process open past shutdown.
 */
function sleepUntilAborted(ms: number, signal: AbortSignal): Promise<void> {
    if (signal.aborted || ms <= 0) {
        return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
        const timer = setTimeout(() => {
            cleanup();
            resolve();
        }, ms);
        timer.unref();
        const onAbort = (): void => {
            clearTimeout(timer);
            cleanup();
            resolve();
        };
        const cleanup = (): void => signal.removeEventListener('abort', onAbort);
        signal.addEventListener('abort', onAbort, { once: true });
    });
}
