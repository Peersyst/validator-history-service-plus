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
        version: '2.0.0',
        networkId: null,
        advertisedEndpoints: [],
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
                ip: '45.55.10.1',
                port: 51235,
                completeLedgers: '150-200',
                version: '2.0.0',
            },
            {
                publicKey: 'B',
                ip: null,
                port: null,
                completeLedgers: '100-200',
                version: '1.9.0',
            },
            {
                publicKey: 'C',
                ip: '45.55.10.3',
                port: 51235,
                completeLedgers: '100000-200000',
                version: '2.0.0',
            },
        ],
    },
    '45.55.10.1': {
        thisNode: server('A', '150-200'),
        peers: [
            {
                publicKey: 'S',
                ip: '45.55.10.9',
                port: 51235,
                completeLedgers: '100-200',
                version: '2.0.0',
            },
            {
                publicKey: 'E',
                ip: '45.55.10.5',
                port: 51235,
                completeLedgers: '150-200',
                version: '2.0.0',
            },
        ],
    },
    '45.55.10.5': { thisNode: server('E', '150-200'), peers: [] },
};

const graphFetcher: CrawlFetcher = async (host) => {
    const node = graph[host];
    return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
};

const deps = (fetchCrawl: CrawlFetcher) => ({
    fetchCrawl,
    normalizeKey: identityKey,
    now,
    signal: new AbortController().signal,
    concurrency: 4,
    ledgerRangeThreshold: 100000,
    expectedNetworkId: null,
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

        const listings = new Map(data.peerListings.map((snapshot) => [snapshot.sourceNodePublicKey, snapshot]));
        expect(listings.get(identityKey('S'))?.listedNodePublicKeys).toEqual(['A', 'B', 'C']);
        expect(listings.get(identityKey('A'))?.listedNodePublicKeys).toEqual(['S', 'E']);
        expect(listings.get(identityKey('E'))?.listedNodePublicKeys).toEqual([]);
        // C stays outside discovery because of its ledger range, while still remaining an irreducible
        // edge listed by the directly crawled source.
        expect(nodes.has('C')).toBe(false);
    });

    it('normalizes and deduplicates listed identities without emitting invalid or self edges', async () => {
        const source: RawCrawl = {
            thisNode: server('S', '100-200'),
            peers: [
                { publicKey: 'p', ip: null, port: null, completeLedgers: '500000-600000', version: null },
                { publicKey: 'P', ip: null, port: null, completeLedgers: '500000-600000', version: null },
                { publicKey: 'invalid', ip: null, port: null, completeLedgers: '100-200', version: null },
                { publicKey: 's', ip: null, port: null, completeLedgers: '100-200', version: null },
            ],
        };
        const data = await crawl([{ host: 'seed' }], {
            ...deps(async () => ({ ok: true, node: source, peerPort: 51235 })),
            normalizeKey: (raw) => (raw === 'invalid' ? null : (raw.toUpperCase() as NodePublicKey)),
        });

        expect(data.peerListings).toEqual([
            { sourceNodePublicKey: 'S', listedNodePublicKeys: ['P'], observedAt: now() },
        ]);
        expect([...byKey(data).keys()]).toEqual(['S']);
    });

    it('keeps the latest authoritative listing snapshot when two endpoints resolve to the same source', async () => {
        // A regressive injected clock makes completion order disagree with observation time. The later
        // completion must not replace the newer direct observation for the same canonical source.
        const seenAt = [new Date('2026-05-01T00:00:01.000Z'), new Date('2026-05-01T00:00:00.000Z')];
        const nodes: Record<string, RawCrawl> = {
            first: {
                thisNode: server('S', '100-200'),
                peers: [{ publicKey: 'A', ip: null, port: null, completeLedgers: '100-200', version: null }],
            },
            second: {
                thisNode: server('S', '100-200'),
                peers: [{ publicKey: 'B', ip: null, port: null, completeLedgers: '100-200', version: null }],
            },
        };
        const data = await crawl([{ host: 'first' }, { host: 'second' }], {
            ...deps(async (host) => ({ ok: true, node: nodes[host]!, peerPort: 51235 })),
            now: () => seenAt.shift()!,
        });

        expect(data.peerListings).toEqual([
            { sourceNodePublicKey: 'S', listedNodePublicKeys: ['A'], observedAt: new Date('2026-05-01T00:00:01.000Z') },
        ]);
    });

    it('reports success with a failed-fetch count when a peer is unreachable', async () => {
        const fetcher: CrawlFetcher = async (host) => {
            if (host === '45.55.10.1') {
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
                        ip: '192.168.1.50',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                    },
                ],
            },
            '192.168.1.50': { thisNode: server('X', '150-200'), peers: [] },
        };
        const visited: string[] = [];
        const fetcher: CrawlFetcher = async (host) => {
            visited.push(host);
            const node = privateGraph[host];
            return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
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
                        ip: null,
                        port: null,
                        completeLedgers: '100-200',
                        version: '1.0.0',
                    },
                    {
                        publicKey: 'A',
                        ip: '45.55.10.1',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                    },
                ],
            },
            '45.55.10.1': {
                thisNode: server('A', '150-200'),
                peers: [
                    {
                        publicKey: 'P',
                        ip: '45.55.10.7',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                    },
                ],
            },
            '45.55.10.7': { thisNode: server('P', '150-200', { version: '9.9.9' }), peers: [] },
        };
        const fetcher: CrawlFetcher = async (host) => {
            const node = shadowGraph[host];
            return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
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
                        ip: '45.55.10.9',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '1.0.0',
                    },
                    {
                        publicKey: 'A',
                        ip: '45.55.10.1',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                    },
                ],
            },
            '45.55.10.1': {
                thisNode: server('A', '150-200'),
                peers: [
                    {
                        publicKey: 'P',
                        ip: '45.55.10.7',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                    },
                ],
            },
            '45.55.10.7': { thisNode: server('P', '150-200', { version: '9.9.9' }), peers: [] },
        };
        const fetcher: CrawlFetcher = async (host) => {
            if (host === '45.55.10.9') {
                return { ok: false, reason: 'timeout' };
            }
            const node = shadowGraph[host];
            return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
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

    it('ranks a seed timeout over a seed error when no seed reaches a node', async () => {
        // Two seeds fail differently: one times out, one errors, and neither reaches a live node. The
        // result must be 'timeout' so a slow or unreachable network is not reported as a hard failure.
        // Homogeneous fetchers cannot catch an inverted precedence; a mixed run pins it.
        const mixedFetcher: CrawlFetcher = async (host) =>
            host === 'slow' ? { ok: false, reason: 'timeout' } : { ok: false, reason: 'error' };

        // The erroring seed is listed first so a first-status-wins bug would surface as 'error'.
        const data = await crawl([{ host: 'down' }, { host: 'slow' }], deps(mixedFetcher));
        expect(data.result).toBe('timeout');
        expect(data.nodesDiscovered).toBe(0);
    });

    it('accepts matching and missing direct network ids', async () => {
        const matching = await crawl(
            [{ host: 'matching' }],
            {
                ...deps(async () => ({
                    ok: true,
                    node: { thisNode: server('M', '100-200', { networkId: 21337 }), peers: [] },
                    peerPort: 51235,
                })),
                expectedNetworkId: 21337,
            },
        );
        const missing = await crawl(
            [{ host: 'missing' }],
            {
                ...deps(async () => ({
                    ok: true,
                    node: { thisNode: server('N', '100-200'), peers: [] },
                    peerPort: 51235,
                })),
                expectedNetworkId: 21337,
            },
        );

        expect(matching.result).toBe('success');
        expect([...byKey(matching).keys()]).toEqual(['M']);
        expect(missing.result).toBe('success');
        expect([...byKey(missing).keys()]).toEqual(['N']);
    });

    it('counts a direct network mismatch as failed without recording or recursing through the response', async () => {
        const visited: string[] = [];
        const mismatched: RawCrawl = {
            thisNode: server('S', '100-200', { networkId: 21337 }),
            peers: [
                {
                    publicKey: 'P',
                    ip: '45.55.10.7',
                    port: 51235,
                    completeLedgers: '100-200',
                    version: '2.0.0',
                },
            ],
        };
        const data = await crawl(
            [{ host: '45.55.10.1', port: 51235 }],
            {
                ...deps(async (host) => {
                    visited.push(host);
                    return { ok: true, node: mismatched, peerPort: 51235 };
                }),
                expectedNetworkId: 0,
            },
        );

        expect(visited).toEqual(['45.55.10.1']);
        expect(data).toMatchObject({
            observations: [],
            peerListings: [],
            nodesDiscovered: 0,
            result: 'error',
            failedFetches: 1,
            streamCandidates: [],
            directEndpoints: [],
        });
    });
});

describe('stream candidates', () => {
    function fetcherFor(nodes: Record<string, RawCrawl>): CrawlFetcher {
        return async (host) => {
            const node = nodes[host];
            return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
        };
    }

    function candidatesByKey(data: Awaited<ReturnType<typeof crawl>>) {
        return new Map(data.streamCandidates.map((c) => [c.nodePublicKey as string, c]));
    }

    it('surfaces one candidate per public listed peer and per directly crawled peer', async () => {
        const data = await crawl([{ host: 'seed', port: 51235 }], deps(graphFetcher));

        const candidates = candidatesByKey(data);
        // B has no ip, C is out of range: neither becomes a candidate.
        expect([...candidates.keys()].sort()).toEqual(['A', 'E', 'S']);
        expect(candidates.get('A')).toEqual({ nodePublicKey: 'A', ip: '45.55.10.1', source: 'direct' });
        expect(candidates.get('E')).toEqual({ nodePublicKey: 'E', ip: '45.55.10.5', source: 'direct' });
        // S was reached through the configured seed host, so its only candidate ip is its listing by A.
        expect(candidates.get('S')).toEqual({ nodePublicKey: 'S', ip: '45.55.10.9', source: 'listed' });
    });

    it('never turns private, loopback, link-local, or hostname peer ips into candidates', async () => {
        const peers = [
            { ip: '192.168.1.50', publicKey: 'X1' },
            { ip: '127.0.0.1', publicKey: 'X2' },
            { ip: '169.254.169.254', publicKey: 'X3' },
            { ip: 'node.example.com', publicKey: 'X4' },
            { ip: '::ffff:10.0.0.7', publicKey: 'X5' },
        ].map(({ ip, publicKey }) => ({
            publicKey,
            ip,
            port: null,
            completeLedgers: '150-200',
            version: '2.0.0',
        }));
        const data = await crawl(
            [{ host: 'seed', port: 51235 }],
            deps(fetcherFor({ seed: { thisNode: server('S', '100-200'), peers } })),
        );

        expect(data.streamCandidates).toEqual([]);
    });

    it('does not make a configured seed host a candidate, even when the seed is a public ip', async () => {
        const data = await crawl(
            [{ host: '45.55.10.50', port: 51235 }],
            deps(fetcherFor({ '45.55.10.50': { thisNode: server('S', '100-200'), peers: [] } })),
        );

        expect(data.result).toBe('success');
        expect(data.streamCandidates).toEqual([]);
    });

    it('keeps a public listed ip with an unusable crawl port as a portless candidate', async () => {
        const data = await crawl(
            [{ host: 'seed', port: 51235 }],
            deps(
                fetcherFor({
                    seed: {
                        thisNode: server('S', '100-200'),
                        peers: [
                            {
                                publicKey: 'P',
                                ip: '::ffff:45.55.10.77',
                                port: null,
                                completeLedgers: '150-200',
                                version: '2.0.0',
                            },
                        ],
                    },
                }),
            ),
        );

        // The crawl port never leaks into stream candidates: the candidate is the bare public ip,
        // normalized from its IPv4-mapped form.
        expect(data.streamCandidates).toEqual([{ nodePublicKey: 'P', ip: '45.55.10.77', source: 'listed' }]);
    });

    it('normalizes an expanded IPv4-mapped listing to the same bare candidate key', async () => {
        const data = await crawl(
            [{ host: 'seed', port: 51235 }],
            deps(
                fetcherFor({
                    seed: {
                        thisNode: server('S', '100-200'),
                        peers: [
                            {
                                publicKey: 'P',
                                ip: '0:0:0:0:0:FFFF:45.55.10.77',
                                port: null,
                                completeLedgers: '150-200',
                                version: '2.0.0',
                            },
                        ],
                    },
                }),
            ),
        );

        // Any valid v4-mapped spelling collapses to one endpoint identity, so the recorded candidate
        // key is the bare dotted-quad regardless of how the peer advertised it.
        expect(data.streamCandidates).toEqual([{ nodePublicKey: 'P', ip: '45.55.10.77', source: 'listed' }]);
    });

    it('prefers a direct crawl ip over listings and the latest sighting within the same strength', async () => {
        const preferenceGraph: Record<string, RawCrawl> = {
            seed: {
                thisNode: server('S', '100-200'),
                peers: [
                    {
                        publicKey: 'A',
                        ip: '45.55.10.1',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                    },
                    {
                        publicKey: 'L',
                        ip: '45.55.10.10',
                        port: null,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                    },
                ],
            },
            '45.55.10.1': {
                thisNode: server('A', '150-200'),
                peers: [
                    {
                        publicKey: 'L',
                        ip: '45.55.10.11',
                        port: null,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                    },
                    {
                        publicKey: 'E',
                        ip: '45.55.10.5',
                        port: 51235,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                    },
                ],
            },
            '45.55.10.5': {
                thisNode: server('E', '150-200'),
                peers: [
                    {
                        publicKey: 'A',
                        ip: '45.55.10.99',
                        port: null,
                        completeLedgers: '150-200',
                        version: '2.0.0',
                    },
                ],
            },
        };

        const data = await crawl([{ host: 'seed', port: 51235 }], deps(fetcherFor(preferenceGraph)));

        const candidates = candidatesByKey(data);
        // A was crawled directly at .1. E's later listing of A at .99 must not downgrade it.
        expect(candidates.get('A')).toEqual({ nodePublicKey: 'A', ip: '45.55.10.1', source: 'direct' });
        // L was only ever listed. The later sighting (.11 via A) wins over the earlier one (.10).
        expect(candidates.get('L')).toEqual({ nodePublicKey: 'L', ip: '45.55.10.11', source: 'listed' });
    });

    it('carries direct server advertisements only on the corresponding direct candidate', async () => {
        const endpointGraph: Record<string, RawCrawl> = {
            seed: {
                thisNode: server('S', '100-200', {
                    advertisedEndpoints: [{ scheme: 'wss', port: 444 }],
                }),
                peers: [
                    {
                        publicKey: 'D',
                        ip: '45.55.10.4',
                        port: 51235,
                        completeLedgers: '100-200',
                        version: '2.0.0',
                    },
                    {
                        publicKey: 'L',
                        ip: '45.55.10.8',
                        port: null,
                        completeLedgers: '100-200',
                        version: '2.0.0',
                    },
                ],
            },
            '45.55.10.4': {
                thisNode: server('D', '100-200', {
                    advertisedEndpoints: [
                        { scheme: 'ws', port: 6006 },
                        { scheme: 'wss', port: 443 },
                    ],
                }),
                peers: [],
            },
        };

        const data = await crawl([{ host: 'seed', port: 51235 }], deps(fetcherFor(endpointGraph)));
        const candidates = candidatesByKey(data);

        expect(candidates.get('D')).toEqual({
            nodePublicKey: 'D',
            ip: '45.55.10.4',
            source: 'direct',
            advertisedEndpoints: [
                { scheme: 'ws', port: 6006 },
                { scheme: 'wss', port: 443 },
            ],
        });
        expect(candidates.get('L')).toEqual({ nodePublicKey: 'L', ip: '45.55.10.8', source: 'listed' });
        expect(candidates.has('S')).toBe(false);
    });
});

describe('direct endpoints', () => {
    function directByKey(data: Awaited<ReturnType<typeof crawl>>) {
        return new Map(data.directEndpoints.map((e) => [e.nodePublicKey as string, e]));
    }

    it('records a direct endpoint per first-hand public peer, with the answering peer port', async () => {
        const data = await crawl([{ host: 'seed', port: 51235 }], deps(graphFetcher));

        const endpoints = directByKey(data);
        // A and E were reached first-hand at public IPs. S came through a hostname seed (no IP to record),
        // B is listed-only (no endpoint), C is out of range.
        expect([...endpoints.keys()].sort()).toEqual(['A', 'E']);
        expect(endpoints.get('A')).toEqual({ nodePublicKey: 'A', ip: '45.55.10.1', peerPort: 51235 });
        expect(endpoints.get('E')).toEqual({ nodePublicKey: 'E', ip: '45.55.10.5', peerPort: 51235 });
    });

    it('records a direct endpoint for a public-IP seed literal', async () => {
        const seedFetcher: CrawlFetcher = async (host) => {
            const node = host === '45.55.10.50' ? { thisNode: server('S', '100-200'), peers: [] } : undefined;
            return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
        };
        const data = await crawl([{ host: '45.55.10.50', port: 51235 }], deps(seedFetcher));

        expect(data.directEndpoints).toEqual([{ nodePublicKey: 'S', ip: '45.55.10.50', peerPort: 51235 }]);
    });

    it('records no direct endpoint for a hostname seed or a listed-only peer', async () => {
        const hostnameSeedFetcher: CrawlFetcher = async (host) => {
            const node =
                host === 'seed.example.com'
                    ? {
                          thisNode: server('S', '100-200'),
                          peers: [
                              { publicKey: 'B', ip: null, port: null, completeLedgers: '100-200', version: '2.0.0' },
                          ],
                      }
                    : undefined;
            return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
        };
        const data = await crawl([{ host: 'seed.example.com', port: 51235 }], deps(hostnameSeedFetcher));

        // The hostname seed has no IP literal to record, and B is listed-only: no direct endpoints at all.
        expect(data.directEndpoints).toEqual([]);
    });
});
