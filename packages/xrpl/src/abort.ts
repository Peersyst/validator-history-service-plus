export type OperationRace<T> = { readonly kind: 'completed'; readonly value: T } | { readonly kind: 'aborted' };

export function raceOperationWithSignal<T>(operation: Promise<T>, signal: AbortSignal): Promise<OperationRace<T>> {
    return new Promise((resolve, reject) => {
        let settled = false;
        const finish = (result: OperationRace<T>) => {
            if (settled) return;
            settled = true;
            signal.removeEventListener('abort', onAbort);
            resolve(result);
        };
        const onAbort = () => finish({ kind: 'aborted' });
        signal.addEventListener('abort', onAbort, { once: true });
        operation.then(
            (value) => finish({ kind: 'completed', value }),
            (error: unknown) => {
                // The rejection handler remains attached after cancellation, so a late failure is observed.
                if (settled) return;
                settled = true;
                signal.removeEventListener('abort', onAbort);
                reject(error);
            },
        );
        if (signal.aborted) onAbort();
    });
}
