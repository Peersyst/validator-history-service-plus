/** A counting semaphore that caps concurrent executions. */
export interface Semaphore {
    run<T>(fn: () => Promise<T>): Promise<T>;
}

/**
 * Build a counting semaphore. The crawler uses it to bound concurrent `/crawl` fetches while leaving
 * the recursion tree itself unbounded: a slot is held only for the duration of `fn`, never while a
 * caller awaits its children, so there is no deadlock.
 */
export function createSemaphore(max: number): Semaphore {
    let active = 0;
    const waiters: Array<() => void> = [];

    const acquire = async (): Promise<void> => {
        if (active < max) {
            active++;
            return;
        }
        // Wait for a slot to be handed over by release(). Active is not incremented here because the
        // releasing call hands its slot directly to the next waiter.
        await new Promise<void>((resolve) => waiters.push(resolve));
    };

    const release = (): void => {
        const next = waiters.shift();
        if (next) {
            next(); // hand the slot to the next waiter, active stays the same
        } else {
            active--;
        }
    };

    return {
        async run<T>(fn: () => Promise<T>): Promise<T> {
            await acquire();
            try {
                return await fn();
            } finally {
                release();
            }
        },
    };
}
