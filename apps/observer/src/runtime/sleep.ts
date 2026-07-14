/**
 * Abort-aware delay shared by retry loops. The two policy bits are the caller's failure semantics:
 * `onAbort` picks whether cancellation resolves (caller re-checks the signal) or rejects with
 * `signal.reason`, and `unref` keeps a detached retry timer from holding the process open. The abort
 * listener is always removed, whichever side settles first.
 */
export function sleepOrAbort(
    ms: number,
    signal: AbortSignal,
    opts: { readonly unref?: boolean; readonly onAbort: 'resolve' | 'reject' },
): Promise<void> {
    if (signal.aborted) {
        return opts.onAbort === 'reject' ? Promise.reject(signal.reason) : Promise.resolve();
    }
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
            cleanup();
            resolve();
        }, ms);
        if (opts.unref === true) {
            timer.unref();
        }
        const onAbort = (): void => {
            clearTimeout(timer);
            cleanup();
            if (opts.onAbort === 'reject') {
                reject(signal.reason);
            } else {
                resolve();
            }
        };
        const cleanup = (): void => signal.removeEventListener('abort', onAbort);
        signal.addEventListener('abort', onAbort, { once: true });
    });
}
