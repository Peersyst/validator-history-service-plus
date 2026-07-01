/**
 * A counting semaphore that caps concurrent executions. The crawler uses it to bound concurrent
 * `/crawl` fetches while leaving the recursion tree itself unbounded: a slot is held only for the
 * duration of `fn`, never while a caller awaits its children, so there is no deadlock.
 */
export class Semaphore {
    private active = 0;
    private readonly waiters: Array<() => void> = [];

    constructor(private readonly max: number) {}

    async run<T>(fn: () => Promise<T>): Promise<T> {
        await this.acquire();
        try {
            return await fn();
        } finally {
            this.release();
        }
    }

    private async acquire(): Promise<void> {
        if (this.active < this.max) {
            this.active++;
            return;
        }
        // Wait for a slot to be handed over by release(). Active is not incremented here because the
        // releasing call hands its slot directly to the next waiter.
        await new Promise<void>((resolve) => this.waiters.push(resolve));
    }

    private release(): void {
        const next = this.waiters.shift();
        if (next) {
            next(); // hand the slot to the next waiter, active stays the same
        } else {
            this.active--;
        }
    }
}
