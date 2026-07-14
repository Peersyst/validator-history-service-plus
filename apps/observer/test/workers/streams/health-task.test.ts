import { describe, expect, it, jest } from '@jest/globals';
import type { Fact } from '@vhs-plus/facts';
import pino from 'pino';
import { Scheduler } from '../../../src/runtime/scheduler.ts';
import { createStreamHealth, createStreamHealthTask } from '../../../src/workers/streams/health.ts';

const flush = (): Promise<void> => new Promise<void>((resolve) => setImmediate(resolve));

describe('stream health task', () => {
    it('enqueues an observer status sample on start and every interval, even with no candidates', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const facts: Fact[] = [];
            const health = createStreamHealth();
            const scheduler = new Scheduler({ logger: pino({ level: 'silent' }) });
            scheduler.register(
                createStreamHealthTask({
                    writer: { enqueue: (fact) => facts.push(fact) },
                    health,
                    version: '1.2.3',
                    intervalMs: 30000,
                    now: () => new Date('2026-07-01T00:00:00.000Z'),
                }),
            );

            await scheduler.start();
            await flush();
            expect(facts).toHaveLength(1);
            expect(facts[0]).toMatchObject({
                factType: 'observer_status',
                payload: {
                    connectedNodes: 0,
                    ledgerStreamLastMsg: null,
                    validationsStreamLastMsg: null,
                    manifestsStreamLastMsg: null,
                    version: '1.2.3',
                },
            });

            jest.advanceTimersByTime(30000);
            await flush();
            expect(facts).toHaveLength(2);

            await scheduler.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('reports live health values in the queued sample', async () => {
        const facts: Fact[] = [];
        const health = createStreamHealth();
        health.setConnectedNodes(3);
        health.markMessage('ledger', new Date('2026-07-01T00:00:01.000Z'));
        const task = createStreamHealthTask({
            writer: { enqueue: (fact) => facts.push(fact) },
            health,
            version: '1.2.3',
            intervalMs: 30000,
            now: () => new Date('2026-07-01T00:00:02.000Z'),
        });

        await task.run({
            task: 'stream-health',
            signal: new AbortController().signal,
            logger: pino({ level: 'silent' }),
        });

        expect(facts[0]).toMatchObject({
            factType: 'observer_status',
            payload: {
                observedAt: new Date('2026-07-01T00:00:02.000Z'),
                connectedNodes: 3,
                ledgerStreamLastMsg: new Date('2026-07-01T00:00:01.000Z'),
            },
        });
    });
});
