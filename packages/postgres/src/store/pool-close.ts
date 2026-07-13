/**
 * Await a pool close without ever blocking past the shared shutdown deadline.
 *
 * `ObserverStore.close` runs last in reverse teardown order, so its `pool.end()` is the final step
 * before the process exits. A pool that cannot end (a wedged connection, an unreachable server) would
 * otherwise hold `close()` open until the shutdown watchdog force-exits the process. Start the close,
 * but stop awaiting it the instant the shared signal aborts. The rejection observer stays attached, so
 * a `pool.end()` failure landing after we detach is observed rather than surfacing as an unhandled
 * rejection while shutdown winds down. A close that settles within budget resolves or rejects normally,
 * preserving the ordinary full-close contract.
 *
 * This is deliberately a narrow, package-local helper: `packages/postgres` must not depend on the
 * observer runtime, so it cannot reuse the observer's shutdown primitives.
 */
export function closePoolWithinShutdown(closing: Promise<void>, signal: AbortSignal | undefined): Promise<void> {
    if (signal === undefined) {
        return closing;
    }
    if (signal.aborted) {
        // The deadline already elapsed: never begin awaiting pool.end(). Observe a late rejection so it
        // cannot crash the process while the watchdog forces it down.
        void closing.catch(() => undefined);
        return Promise.resolve();
    }
    return new Promise<void>((resolve, reject) => {
        const onAbort = (): void => {
            cleanup();
            // Detach: an unresponsive pool.end() must not overrun the watchdog. The then-rejection
            // handler attached below stays live, so a failure after this point is observed, not unhandled.
            resolve();
        };
        const cleanup = (): void => signal.removeEventListener('abort', onAbort);
        signal.addEventListener('abort', onAbort, { once: true });
        closing.then(
            () => {
                cleanup();
                resolve();
            },
            (cause: unknown) => {
                cleanup();
                reject(cause);
            },
        );
    });
}
