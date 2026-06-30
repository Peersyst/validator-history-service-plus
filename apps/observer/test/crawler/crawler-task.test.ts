import { describe, it, expect } from '@jest/globals';
import type { Fact, NodeObservation, NodePublicKey } from '@vhs-plus/domain';
import type { CrawlFetcher, RawCrawl } from '@vhs-plus/xrpl';
import { createCrawlerTask } from '../../src/crawler/crawler-task.ts';
import type { Logger } from '../../src/runtime/logger.ts';

const silentLogger: Logger = { debug() {}, info() {}, warn() {}, error() {} };
const now = (): Date => new Date('2026-05-01T00:00:00.000Z');
const ctx = { task: 'crawler', signal: new AbortController().signal, logger: silentLogger };

function server(publicKey: string) {
    return {
        publicKey,
        completeLedgers: '100-200',
        serverState: 'full',
        ioLatencyMs: 1,
        loadFactorServer: 1,
        uptimeS: 10,
        version: '2.0.0',
    };
}

function recorder() {
    const facts: Fact[] = [];
    const calls: string[] = [];
    const observations: Array<readonly NodeObservation[]> = [];
    return {
        facts,
        calls,
        observations,
        writer: { enqueue: (fact: Fact) => facts.push(fact) },
        store: {
            startCrawl: async () => {
                calls.push('start');
            },
            endCrawl: async (args: { result: string }) => {
                calls.push(`end:${args.result}`);
            },
            recordNodeObservations: async (obs: readonly NodeObservation[]) => {
                observations.push(obs);
            },
        },
    };
}

const baseDeps = (r: ReturnType<typeof recorder>, fetchCrawl: CrawlFetcher) => ({
    writer: r.writer,
    store: r.store,
    fetchCrawl,
    normalizeKey: (raw: string) => raw as NodePublicKey,
    seeds: [{ host: 'seed', port: 51235 }],
    intervalMs: 120000,
    concurrency: 4,
    ledgerRangeThreshold: 100000,
    logger: silentLogger,
    now,
});

const seedGraph: CrawlFetcher = async (host) => {
    const graph: Record<string, RawCrawl> = { seed: { thisNode: server('S'), peers: [] } };
    const node = graph[host];
    return node ? { ok: true, node } : { ok: false, reason: 'error' };
};

describe('createCrawlerTask', () => {
    it('throws when no seeds are configured', () => {
        const r = recorder();
        expect(() =>
            createCrawlerTask({
                ...baseDeps(r, async () => ({ ok: false, reason: 'error' })),
                seeds: [],
            }),
        ).toThrow(/CRAWL_SEEDS/);
    });

    it('starts a crawl, records node observations, and ends with success', async () => {
        const r = recorder();
        const task = createCrawlerTask(baseDeps(r, seedGraph));

        await task.run(ctx);

        expect(r.calls).toEqual(['start', 'end:success']);
        expect(r.facts).toHaveLength(0);
        expect(r.observations).toHaveLength(1);
        expect(r.observations[0]).toMatchObject([
            { direct: true, oldestLedger: 100, newestLedger: 200, version: '2.0.0' },
        ]);
    });

    it('records observations every crawl without doing node-history change-gating', async () => {
        const r = recorder();
        const task = createCrawlerTask(baseDeps(r, seedGraph));

        await task.run(ctx);
        await task.run(ctx);

        expect(r.observations).toHaveLength(2);
        expect(r.facts).toHaveLength(0);
    });

    it('enqueues a collector_event on a non-success crawl', async () => {
        const r = recorder();
        const task = createCrawlerTask(baseDeps(r, async () => ({ ok: false, reason: 'timeout' })));

        await task.run(ctx);

        expect(r.calls).toEqual(['start', 'end:timeout']);
        const events = r.facts.filter((f) => f.table === 'collector_event');
        expect(events).toHaveLength(1);
        expect(events[0]).toMatchObject({
            table: 'collector_event',
            payload: { kind: 'crawl_incomplete', reason: 'timeout' },
        });
    });

    it('marks an aborted crawl as interrupted before rethrowing', async () => {
        const r = recorder();
        const controller = new AbortController();
        controller.abort();
        const task = createCrawlerTask(
            baseDeps(r, async (_host, _port, signal) => {
                expect(signal.aborted).toBe(true);
                throw new Error('aborted');
            }),
        );

        await expect(task.run({ task: 'crawler', signal: controller.signal, logger: silentLogger })).rejects.toThrow(
            'aborted',
        );

        expect(r.calls).toEqual(['start', 'end:interrupted']);
    });
});
