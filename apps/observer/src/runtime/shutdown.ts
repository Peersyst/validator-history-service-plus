import type { Logger } from './logger.ts';

/**
 * Short local settling window a producer allows its owned work to unwind during shutdown before it
 * detaches. The shared cooperative grace period is configured by the caller, but a producer that has
 * already requested cancellation only needs a moment for an in-flight task to observe the abort and
 * return. Capping the wait here, rather than letting it run to the shared deadline, is what keeps one task
 * abort from consuming the entire grace period: producers stop ahead of the writer in reverse teardown
 * order, so a full-grace wait here would hand the writer drain and the PostgreSQL close that follow an
 * already-elapsed budget. Producers stop serially, so the total cost is a small multiple of this cap.
 */
export const PRODUCER_SHUTDOWN_SETTLE_CAP_MS = 2_000;

/**
 * Await owned background work without ever blocking past the shutdown deadline. Resolves as soon as
 * every task settles, the local `settleCapMs` window elapses, or the shared signal aborts, whichever
 * comes first.
 *
 * A component stops serially ahead of the writer in reverse teardown order, so one task that ignores
 * its own abort must not hold `stop()` open: that would starve the writer drain and the PostgreSQL
 * close that follow. The local cap bounds the wait to a short window so the bulk of the shared grace
 * period stays available for those later stages. Every task keeps a rejection observer attached up
 * front, so one that settles after we have stopped awaiting it is logged rather than surfacing as an
 * unhandled rejection that crashes the process mid-shutdown.
 */
export function awaitOwnedWorkWithinShutdown(args: {
    readonly tasks: Iterable<Promise<void>>;
    readonly signal: AbortSignal | undefined;
    readonly settleCapMs?: number;
    readonly logger: Logger;
    readonly module: string;
    readonly message: string;
}): Promise<void> {
    const observed = [...args.tasks].map((task) =>
        task.catch((cause: unknown) => {
            args.logger.error({ module: args.module, err: cause }, args.message);
        }),
    );
    const settled = Promise.all(observed).then(() => undefined);
    return settleOrAbort(settled, args.signal, args.settleCapMs);
}

/**
 * Resolve when `settled` finishes, the signal aborts, or the optional local `capMs` window elapses,
 * whichever comes first. `settled` must not reject: callers attach their own rejection observers before
 * handing it here, so an abort or cap simply stops the wait early and leaves the still-pending work
 * observed elsewhere.
 */
export function settleOrAbort(settled: Promise<void>, signal: AbortSignal | undefined, capMs?: number): Promise<void> {
    if (signal === undefined && capMs === undefined) {
        return settled;
    }
    if (signal?.aborted) {
        return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
        let capTimer: ReturnType<typeof setTimeout> | undefined;
        const finish = (): void => {
            cleanup();
            resolve();
        };
        const cleanup = (): void => {
            signal?.removeEventListener('abort', finish);
            if (capTimer !== undefined) {
                clearTimeout(capTimer);
            }
        };
        signal?.addEventListener('abort', finish, { once: true });
        if (capMs !== undefined) {
            capTimer = setTimeout(finish, capMs);
            // Never hold the process open just to run out this local cap: the shared deadline owns the
            // hard limit, and the process may exit the instant the remaining teardown finishes.
            capTimer.unref();
        }
        void settled.then(finish);
    });
}
