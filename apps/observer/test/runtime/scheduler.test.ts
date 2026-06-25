import { describe, it, expect, jest } from '@jest/globals';
import pino from 'pino';
import { Scheduler } from '../../src/runtime/scheduler.ts';

const silentLogger = (): pino.Logger => pino({ level: 'silent' });

const flush = (): Promise<void> => new Promise<void>((resolve) => setImmediate(resolve));

describe('scheduler', () => {
    it('runs task on each tick', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const scheduler = new Scheduler({ logger: silentLogger() });
            let count = 0;
            scheduler.register({ name: 't', intervalMs: 100, run: () => void count++ });
            await scheduler.start();
            jest.advanceTimersByTime(100);
            await flush();
            jest.advanceTimersByTime(100);
            await flush();
            expect(count).toBe(2);
            await scheduler.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('runOnStart fires immediately', async () => {
        const scheduler = new Scheduler({ logger: silentLogger() });
        let count = 0;
        scheduler.register({ name: 't', intervalMs: 100000, runOnStart: true, run: () => void count++ });
        await scheduler.start();
        await flush();
        expect(count).toBe(1);
        await scheduler.stop();
    });

    it('isolates and logs task errors without crashing', async () => {
        let errors = 0;
        const logger = silentLogger();
        logger.error = () => void errors++;
        const scheduler = new Scheduler({ logger });
        scheduler.register({
            name: 'boom',
            intervalMs: 100000,
            runOnStart: true,
            run: () => {
                throw new Error('fail');
            },
        });
        await scheduler.start();
        await flush();
        expect(errors).toBe(1);
        await scheduler.stop();
    });

    it('skips overlapping run while previous is in flight', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            let starts = 0;
            let release!: () => void;
            const gate = new Promise<void>((resolve) => {
                release = resolve;
            });
            const scheduler = new Scheduler({ logger: silentLogger() });
            scheduler.register({
                name: 'slow',
                intervalMs: 100,
                run: async () => {
                    starts++;
                    await gate;
                },
            });
            await scheduler.start();
            jest.advanceTimersByTime(100);
            await flush();
            jest.advanceTimersByTime(100); // second tick while first still in flight
            await flush();
            expect(starts).toBe(1);
            release();
            await flush();
            await scheduler.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('stop halts further runs', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const scheduler = new Scheduler({ logger: silentLogger() });
            let count = 0;
            scheduler.register({ name: 't', intervalMs: 100, run: () => void count++ });
            await scheduler.start();
            jest.advanceTimersByTime(100);
            await flush();
            await scheduler.stop();
            jest.advanceTimersByTime(100);
            await flush();
            expect(count).toBe(1);
        } finally {
            jest.useRealTimers();
        }
    });
});
