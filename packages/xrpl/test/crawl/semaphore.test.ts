import { describe, expect, it } from '@jest/globals';
import { createSemaphore } from '../../src/crawl/semaphore.ts';

describe('Semaphore', () => {
    it('never runs more than max tasks concurrently', async () => {
        const sem = createSemaphore(2);
        let active = 0;
        let peak = 0;
        const task = async (): Promise<void> => {
            active++;
            peak = Math.max(peak, active);
            await new Promise((resolve) => setImmediate(resolve));
            active--;
        };
        await Promise.all(Array.from({ length: 10 }, () => sem.run(task)));
        expect(peak).toBeLessThanOrEqual(2);
        expect(active).toBe(0);
    });

    it('returns the task result and releases on throw', async () => {
        const sem = createSemaphore(1);
        await expect(sem.run(async () => 42)).resolves.toBe(42);
        await expect(sem.run(async () => Promise.reject(new Error('boom')))).rejects.toThrow('boom');
        // Slot was released despite the throw, so this resolves.
        await expect(sem.run(async () => 'ok')).resolves.toBe('ok');
    });
});
