import { describe, expect, it } from '@jest/globals';
import type { NodeObservation, NodePublicKey } from '@vhs-plus/domain';
import { crawl } from '../../src/crawl/crawler.ts';
import type { CrawlFetcher, CrawlFetchResult, RawCrawl } from '../../src/crawl/types.ts';

const now = (): Date => new Date('2026-05-01T00:00:00.000Z');
const identityKey = (raw: string): NodePublicKey => raw as NodePublicKey;

function server(publicKey: string, completeLedgers: string, extra: Partial<RawCrawl['thisNode']> = {}) {
    return {
        publicKey,
        completeLedgers,
        serverState: 'full',
        ioLatencyMs: 1,
        loadFactorServer: 1,
        uptimeS: 10,
        version: '2.0.0',
        ...extra,
    };
}

// Graph: seed S -> A (out, reachable), B (in, no ip = listed-only), C (out of range = excluded).
//        A -> S (back-ref, already seen), E (out, reachable leaf).
const graph: Record<string, RawCrawl> = {
    seed: {
        thisNode: server('S', '100-200'),
        peers: [
            {
                publicKey: 'A',
                type: 'out',
                ip: '203.0.113.1',
                port: 51235,
                completeLedgers: '150-200',
                version: '2.0.0',
                uptimeS: 5,
            },
            {
                publicKey: 'B',
                type: 'in',
                ip: null,
                port: null,
                completeLedgers: '100-200',
                version: '1.9.0',
                uptimeS: 9,
            },
            {
                publicKey: 'C',
                type: 'out',
                ip: '203.0.113.3',
                port: 51235,
                completeLedgers: '100000-200000',
                version: '2.0.0',
                uptimeS: 1,
            },
        ],
    },
    '203.0.113.1': {
        thisNode: server('A', '150-200'),
        peers: [
            {
                publicKey: 'S',
                type: 'in',
                ip: '203.0.113.9',
                port: 51235,
                completeLedgers: '100-200',
                version: '2.0.0',
                uptimeS: 5,
            },
            {
                publicKey: 'E',
                type: 'out',
                ip: '203.0.113.5',
                port: 51235,
                completeLedgers: '150-200',
                version: '2.0.0',
                uptimeS: 5,
            },
        ],
    },
    '203.0.113.5': { thisNode: server('E', '150-200'), peers: [] },
};

const graphFetcher: CrawlFetcher = async (host) => {
    const node = graph[host];
    return node ? { ok: true, node } : { ok: false, reason: 'error' };
};

const deps = (fetchCrawl: CrawlFetcher) => ({
    fetchCrawl,
    normalizeKey: identityKey,
    now,
    signal: new AbortController().signal,
    concurrency: 4,
    ledgerRangeThreshold: 100000,
});

function byKey(data: { observations: readonly NodeObservation[] }) {
    return new Map(data.observations.map((o): [string, NodeObservation] => [o.publicKey, o]));
}

describe('crawl', () => {
    it('walks the overlay: dedups, excludes out-of-range, keeps listed-only, flags direct sightings', async () => {
        const data = await crawl([{ host: 'seed', port: 51235 }], deps(graphFetcher));

        const nodes = byKey(data);
        expect([...nodes.keys()].sort()).toEqual(['A', 'B', 'E', 'S']); // C excluded
        expect(data.nodesDiscovered).toBe(4);
        expect(data.result).toBe('success');

        // Direct-reached nodes carry the full server block and are flagged direct.
        expect(nodes.get('A')).toMatchObject({ serverState: 'full', version: '2.0.0', direct: true });
        // Listed-only peer carries partial data (no server_state) and is flagged second-hand.
        expect(nodes.get('B')).toMatchObject({ serverState: null, version: '1.9.0', direct: false });
        expect(nodes.get('S')).toMatchObject({ direct: true });
        expect(nodes.get('E')).toMatchObject({ direct: true });
        // observed_at is the per-node fetch time from the injected clock.
        expect(nodes.get('S')?.observedAt.toISOString()).toBe('2026-05-01T00:00:00.000Z');
    });

    it('reports success with a failed-fetch count when a peer is unreachable', async () => {
        const fetcher: CrawlFetcher = async (host) => {
            if (host === '203.0.113.1') {
                return { ok: false, reason: 'error' };
            }
            return graphFetcher(host, undefined, new AbortController().signal);
        };
        const data = await crawl([{ host: 'seed', port: 51235 }], deps(fetcher));
        expect(data.result).toBe('success');
        expect(data.failedFetches).toBe(1);
        // A is still recorded as a listed-only peer of the seed even though its own fetch failed.
        expect(byKey(data).has('A')).toBe(true);
    });

    it('records a peer advertising a non-public endpoint but never recurses into it', async () => {
        // A malicious or misconfigured node lists a routable key pointing at a private address. The
        // peer must be recorded as a listing but its endpoint must never be fetched (SSRF guard).
        const privateGraph: Record<string, RawCrawl> = {
            seed: {
                thisNode: server('S', '100-200'),
                peers: [
                    {
                        publicKey: 'X',
                        type: 'out',
                        ip: '192.168.1.50',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                        uptimeS: 5,
                    },
                ],
            },
            '192.168.1.50': { thisNode: server('X', '150-200'), peers: [] },
        };
        const visited: string[] = [];
        const fetcher: CrawlFetcher = async (host) => {
            visited.push(host);
            const node = privateGraph[host];
            return node ? { ok: true, node } : { ok: false, reason: 'error' };
        };
        const data = await crawl([{ host: 'seed', port: 51235 }], deps(fetcher));

        // X is recorded as a listed-only peer (no direct server block) ...
        expect(byKey(data).get('X')).toMatchObject({ serverState: null });
        // ... and its private endpoint was skipped (not fetched, not counted as a failure).
        expect(visited).toEqual(['seed']);
        expect(data.failedFetches).toBe(0);
    });

    it('still directly fetches a node first seen endpoint-less, then re-listed with an endpoint', async () => {
        // seed S lists P with no endpoint (listed-only) AND lists A (reachable). A lists P WITH an
        // endpoint. P must not be shadowed by the earlier endpoint-less sighting: it gets fetched and
        // upgraded from listed-only (serverState null) to its full server block.
        const shadowGraph: Record<string, RawCrawl> = {
            seed: {
                thisNode: server('S', '100-200'),
                peers: [
                    {
                        publicKey: 'P',
                        type: 'in',
                        ip: null,
                        port: null,
                        completeLedgers: '100-200',
                        version: '1.0.0',
                        uptimeS: 1,
                    },
                    {
                        publicKey: 'A',
                        type: 'out',
                        ip: '203.0.113.1',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                        uptimeS: 5,
                    },
                ],
            },
            '203.0.113.1': {
                thisNode: server('A', '150-200'),
                peers: [
                    {
                        publicKey: 'P',
                        type: 'out',
                        ip: '203.0.113.7',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                        uptimeS: 5,
                    },
                ],
            },
            '203.0.113.7': { thisNode: server('P', '150-200', { version: '9.9.9' }), peers: [] },
        };
        const fetcher: CrawlFetcher = async (host) => {
            const node = shadowGraph[host];
            return node ? { ok: true, node } : { ok: false, reason: 'error' };
        };
        const data = await crawl([{ host: 'seed', port: 51235 }], deps(fetcher));
        const p = byKey(data).get('P');
        // Direct fetch won: full server block, not the listed-only '1.0.0' that the seed advertised.
        expect(p).toMatchObject({ serverState: 'full', version: '9.9.9' });
    });

    it('does not let a stale endpoint shadow a later reachable endpoint for the same key', async () => {
        const shadowGraph: Record<string, RawCrawl> = {
            seed: {
                thisNode: server('S', '100-200'),
                peers: [
                    {
                        publicKey: 'P',
                        type: 'out',
                        ip: '203.0.113.9',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '1.0.0',
                        uptimeS: 5,
                    },
                    {
                        publicKey: 'A',
                        type: 'out',
                        ip: '203.0.113.1',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                        uptimeS: 5,
                    },
                ],
            },
            '203.0.113.1': {
                thisNode: server('A', '150-200'),
                peers: [
                    {
                        publicKey: 'P',
                        type: 'out',
                        ip: '203.0.113.7',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                        uptimeS: 5,
                    },
                ],
            },
            '203.0.113.7': { thisNode: server('P', '150-200', { version: '9.9.9' }), peers: [] },
        };
        const fetcher: CrawlFetcher = async (host) => {
            if (host === '203.0.113.9') {
                return { ok: false, reason: 'timeout' };
            }
            const node = shadowGraph[host];
            return node ? { ok: true, node } : { ok: false, reason: 'error' };
        };

        const data = await crawl([{ host: 'seed', port: 51235 }], deps(fetcher));
        expect(byKey(data).get('P')).toMatchObject({ serverState: 'full', version: '9.9.9' });
        expect(data.failedFetches).toBe(1);
    });

    it('maps a seed timeout to result timeout and an unreachable seed to error', async () => {
        const timeoutFetcher: CrawlFetcher = async () => ({ ok: false, reason: 'timeout' }) as CrawlFetchResult;
        const errorFetcher: CrawlFetcher = async () => ({ ok: false, reason: 'error' }) as CrawlFetchResult;

        const timedOut = await crawl([{ host: 'seed' }], deps(timeoutFetcher));
        expect(timedOut.result).toBe('timeout');
        expect(timedOut.nodesDiscovered).toBe(0);

        const errored = await crawl([{ host: 'seed' }], deps(errorFetcher));
        expect(errored.result).toBe('error');
    });
});
