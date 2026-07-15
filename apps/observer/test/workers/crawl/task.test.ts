import { describe, it, expect } from '@jest/globals';
import {
    parseCrawlRunId,
    Result,
    type CrawlRunId,
    type NodeObservation,
    type NodePeerListingSnapshot,
    type NodePublicKey,
} from '@vhs-plus/domain';
import type { Fact } from '@vhs-plus/facts';
import type { CrawlFetcher, DirectEndpoint, RawCrawl, StreamEndpointCandidate } from '@vhs-plus/xrpl';
import { createCrawlTask } from '../../../src/workers/crawl/task.ts';
import { createNodeAdmission, type NodeAdmission } from '../../../src/workers/crawl/node-admission.ts';
import type { CrawlStore } from '../../../src/workers/crawl/store.ts';
import type { ErrorLogFields, Logger } from '../../../src/runtime/logger.ts';
import { silentLogger } from '../../support/logger.ts';

const now = (): Date => new Date('2026-05-01T00:00:00.000Z');
const ctx = { task: 'crawler', signal: new AbortController().signal, logger: silentLogger };
const crawlId = (): CrawlRunId => {
    const result = parseCrawlRunId(1);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
};

function recordingLogger(): { readonly logger: Logger; readonly errors: readonly ErrorLogFields[] } {
    const errors: ErrorLogFields[] = [];
    return {
        logger: {
            debug() {},
            info() {},
            warn() {},
            error(fields) {
                errors.push(fields);
            },
        },
        errors,
    };
}

function server(publicKey: string, extra: Partial<RawCrawl['thisNode']> = {}) {
    return {
        publicKey,
        completeLedgers: '100-200',
        serverState: 'full',
        version: '2.0.0',
        networkId: null,
        advertisedEndpoints: [],
        ...extra,
    };
}

function recorder() {
    const facts: Fact[] = [];
    const calls: string[] = [];
    const observations: Array<readonly NodeObservation[]> = [];
    const directEndpoints: Array<readonly DirectEndpoint[]> = [];
    const peerListings: Array<readonly NodePeerListingSnapshot[]> = [];
    const store: CrawlStore = {
        startCrawl: async () => {
            calls.push('start');
            return Result.ok(crawlId());
        },
        endCrawl: async (args) => {
            calls.push(`end:${args.result}`);
            return Result.ok();
        },
        recordNodeObservations: async (obs, direct, listings) => {
            observations.push(obs);
            directEndpoints.push(direct);
            peerListings.push(listings);
            return Result.ok();
        },
    };

    return {
        facts,
        calls,
        observations,
        directEndpoints,
        peerListings,
        writer: { enqueue: (fact: Fact) => facts.push(fact) },
        store,
    };
}

// Most tests exercise the crawl flow itself, so they bypass admission decisions with a pass-through adapter.
const passThroughAdmission: NodeAdmission = {
    filterCrawlData: async (data) => ({ data, deferredKeys: 0, droppedOwnKeys: 0 }),
};

const baseDeps = (r: ReturnType<typeof recorder>, fetchCrawl: CrawlFetcher) => ({
    writer: r.writer,
    store: r.store,
    nodeAdmission: passThroughAdmission,
    fetchCrawl,
    normalizeKey: (raw: string) => raw as NodePublicKey,
    seeds: [{ host: 'seed', port: 51235 }],
    intervalMs: 120000,
    concurrency: 4,
    ledgerRangeThreshold: 100000,
    expectedNetworkId: null,
    logger: silentLogger,
    now,
});

const seedGraph: CrawlFetcher = async (host) => {
    const graph: Record<string, RawCrawl> = { seed: { thisNode: server('S'), peers: [] } };
    const node = graph[host];
    return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
};

describe('createCrawlTask', () => {
    it('throws when no seeds are configured', () => {
        const r = recorder();
        expect(() =>
            createCrawlTask({
                ...baseDeps(r, async () => ({ ok: false, reason: 'error' })),
                seeds: [],
            }),
        ).toThrow(/crawl task requires at least one seed/);
    });

    it('starts a crawl, records node observations, and ends with success', async () => {
        const r = recorder();
        const task = createCrawlTask(baseDeps(r, seedGraph));

        await task.run(ctx);

        expect(r.calls).toEqual(['start', 'end:success']);
        expect(r.facts).toHaveLength(0);
        expect(r.observations).toHaveLength(1);
        expect(r.observations[0]).toMatchObject([
            { direct: true, oldestLedger: 100, newestLedger: 200, version: '2.0.0' },
        ]);
        expect(r.peerListings[0]).toEqual([{ sourceNodePublicKey: 'S', listedNodePublicKeys: [], observedAt: now() }]);
    });

    it('passes discovered direct endpoints to recordNodeObservations', async () => {
        const r = recorder();
        // A seed reached at a public IP is a direct endpoint: the crawler surfaces it with the peer port
        // that answered /crawl, and the crawl worker threads it into the same persistence call.
        const publicSeedGraph: CrawlFetcher = async (host) => {
            const graph: Record<string, RawCrawl> = { '45.55.10.7': { thisNode: server('S'), peers: [] } };
            const node = graph[host];
            return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
        };
        const task = createCrawlTask({
            ...baseDeps(r, publicSeedGraph),
            seeds: [{ host: '45.55.10.7', port: 51235 }],
        });

        await task.run(ctx);

        expect(r.directEndpoints).toHaveLength(1);
        expect(r.directEndpoints[0]).toMatchObject([{ nodePublicKey: 'S', ip: '45.55.10.7', peerPort: 51235 }]);
    });

    it('records observations every crawl without doing node-coverage change-gating', async () => {
        const r = recorder();
        const task = createCrawlTask(baseDeps(r, seedGraph));

        await task.run(ctx);
        await task.run(ctx);

        expect(r.observations).toHaveLength(2);
        expect(r.facts).toHaveLength(0);
    });

    it('calls the successful-crawl handler with crawl data after a successful crawl', async () => {
        const r = recorder();
        const snapshots: Array<ReturnType<typeof snapshotOf>> = [];
        function snapshotOf(candidates: readonly unknown[]) {
            return [...candidates];
        }
        const onSuccessfulCrawl = (data: { readonly streamCandidates: readonly unknown[] }) => {
            snapshots.push(snapshotOf(data.streamCandidates));
        };
        const withPeerGraph: CrawlFetcher = async (host) => {
            const graph: Record<string, RawCrawl> = {
                seed: {
                    thisNode: server('S'),
                    peers: [
                        {
                            publicKey: 'P',
                            ip: '45.55.10.7',
                            port: null,
                            completeLedgers: '100-200',
                            version: '2.0.0',
                        },
                    ],
                },
            };
            const node = graph[host];
            return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
        };
        const task = createCrawlTask({ ...baseDeps(r, withPeerGraph), onSuccessfulCrawl });

        await task.run(ctx);

        // Node observations were persisted and the successful crawl data was handed over.
        expect(r.observations).toHaveLength(1);
        expect(snapshots).toHaveLength(1);
        expect(snapshots[0]).toEqual([{ nodePublicKey: 'P', ip: '45.55.10.7', source: 'listed' }]);
    });

    it('treats a null expected network id as no comparison and preserves direct endpoint advertisements', async () => {
        const r = recorder();
        const snapshots: Array<readonly StreamEndpointCandidate[]> = [];
        const advertisedGraph: CrawlFetcher = async (host) => {
            const graph: Record<string, RawCrawl> = {
                seed: {
                    thisNode: server('S'),
                    peers: [
                        {
                            publicKey: 'P',
                            ip: '45.55.10.7',
                            port: 51235,
                            completeLedgers: '100-200',
                            version: '2.0.0',
                        },
                    ],
                },
                '45.55.10.7': {
                    thisNode: server('P', {
                        networkId: 21337,
                        advertisedEndpoints: [{ scheme: 'wss', port: 443 }],
                    }),
                    peers: [],
                },
            };
            const node = graph[host];
            return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
        };
        const task = createCrawlTask({
            ...baseDeps(r, advertisedGraph),
            onSuccessfulCrawl: (data) => {
                snapshots.push([...data.streamCandidates]);
            },
        });

        await task.run(ctx);

        expect(r.calls).toEqual(['start', 'end:success']);
        expect(snapshots).toEqual([
            [
                {
                    nodePublicKey: 'P',
                    ip: '45.55.10.7',
                    source: 'direct',
                    advertisedEndpoints: [{ scheme: 'wss', port: 443 }],
                },
            ],
        ]);
    });

    it('passes a configured expected network id into the crawl comparison', async () => {
        const r = recorder();
        const task = createCrawlTask({
            ...baseDeps(r, async () => ({
                ok: true,
                node: { thisNode: server('S', { networkId: 21337 }), peers: [] },
                peerPort: 51235,
            })),
            expectedNetworkId: 0,
        });

        await task.run(ctx);

        expect(r.calls).toEqual(['start', 'end:error']);
        expect(r.observations).toEqual([[]]);
        expect(r.peerListings).toEqual([[]]);
    });

    it('does not call the successful-crawl handler after a failed or timed-out crawl', async () => {
        const r = recorder();
        const successfulCrawls: unknown[] = [];
        const task = createCrawlTask({
            ...baseDeps(r, async () => ({ ok: false, reason: 'timeout' })),
            onSuccessfulCrawl: (data) => {
                successfulCrawls.push(data);
            },
        });

        await task.run(ctx);

        expect(r.calls).toEqual(['start', 'end:timeout']);
        expect(successfulCrawls).toHaveLength(0);
    });

    it('keeps a successful crawl closed as success when the snapshot handler throws', async () => {
        const r = recorder();
        const logs = recordingLogger();
        const endArgs: Array<{ readonly result: string; readonly nodesDiscovered: number }> = [];
        r.store.endCrawl = async (args) => {
            r.calls.push(`end:${args.result}`);
            endArgs.push({ result: args.result, nodesDiscovered: args.nodesDiscovered });
            return Result.ok();
        };
        const task = createCrawlTask({
            ...baseDeps(r, seedGraph),
            logger: logs.logger,
            onSuccessfulCrawl: () => {
                throw new Error('registry update failed');
            },
        });

        // A failing in-memory snapshot must not reject the task nor corrupt the closed run.
        await expect(task.run(ctx)).resolves.toBeUndefined();

        expect(r.calls).toEqual(['start', 'end:success']);
        expect(endArgs).toEqual([{ result: 'success', nodesDiscovered: 1 }]);
        expect(logs.errors).toHaveLength(1);
        expect(logs.errors[0]).toMatchObject({ module: 'crawler' });
        expect(logs.errors[0]?.err).toBeInstanceOf(Error);
    });

    it('never applies the snapshot on error or interrupted crawls', async () => {
        const rError = recorder();
        const errorCalls: unknown[] = [];
        const errorTask = createCrawlTask({
            ...baseDeps(rError, async () => {
                throw new Error('crawl failed');
            }),
            onSuccessfulCrawl: (data) => {
                errorCalls.push(data);
            },
        });

        await expect(errorTask.run(ctx)).rejects.toThrow('crawl failed');
        expect(rError.calls).toEqual(['start', 'end:error']);
        expect(errorCalls).toHaveLength(0);

        const rInterrupted = recorder();
        const interruptedCalls: unknown[] = [];
        const controller = new AbortController();
        controller.abort();
        const interruptedTask = createCrawlTask({
            ...baseDeps(rInterrupted, async () => {
                throw new Error('aborted');
            }),
            onSuccessfulCrawl: (data) => {
                interruptedCalls.push(data);
            },
        });

        await expect(
            interruptedTask.run({ task: 'crawler', signal: controller.signal, logger: silentLogger }),
        ).rejects.toThrow('aborted');
        expect(rInterrupted.calls).toEqual(['start', 'end:interrupted']);
        expect(interruptedCalls).toHaveLength(0);
    });

    it('enqueues a collector_event on a non-success crawl', async () => {
        const r = recorder();
        const task = createCrawlTask(baseDeps(r, async () => ({ ok: false, reason: 'timeout' })));

        await task.run(ctx);

        expect(r.calls).toEqual(['start', 'end:timeout']);
        const events = r.facts.filter((f) => f.factType === 'collector_event');
        expect(events).toHaveLength(1);
        expect(events[0]).toMatchObject({
            factType: 'collector_event',
            payload: { kind: 'crawl_incomplete', reason: 'timeout' },
        });
    });

    it('marks an aborted crawl as interrupted before rethrowing', async () => {
        const r = recorder();
        const controller = new AbortController();
        controller.abort();
        const task = createCrawlTask(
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

    it('withholds a first-sighting listed key from persistence and stream candidates, then admits it next crawl', async () => {
        const r = recorder();
        const snapshots: Array<readonly StreamEndpointCandidate[]> = [];
        const withPeerGraph: CrawlFetcher = async (host) => {
            const graph: Record<string, RawCrawl> = {
                seed: {
                    thisNode: server('S'),
                    peers: [
                        {
                            publicKey: 'P',
                            ip: '45.55.10.7',
                            port: null,
                            completeLedgers: '100-200',
                            version: '2.0.0',
                        },
                    ],
                },
            };
            const node = graph[host];
            return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
        };
        const task = createCrawlTask({
            ...baseDeps(r, withPeerGraph),
            nodeAdmission: createNodeAdmission({
                loadKnownNodeKeys: async () => [],
                ownNodeKeys: [],
                now,
                stagingTtlMs: 600_000,
            }),
            onSuccessfulCrawl: (data) => {
                snapshots.push([...data.streamCandidates]);
            },
        });

        await task.run(ctx);
        await task.run(ctx);

        // First crawl: P is a lone first sighting, so neither persistence nor the registry sees it.
        expect(r.peerListings[0]).toEqual([{ sourceNodePublicKey: 'S', listedNodePublicKeys: [], observedAt: now() }]);
        expect(r.observations[0]).toMatchObject([{ nodePublicKey: 'S', direct: true }]);
        expect(snapshots[0]).toEqual([]);
        // Second crawl: the recurring sighting admits P everywhere.
        expect(r.peerListings[1]).toEqual([
            { sourceNodePublicKey: 'S', listedNodePublicKeys: ['P'], observedAt: now() },
        ]);
        expect(snapshots[1]).toEqual([{ nodePublicKey: 'P', ip: '45.55.10.7', source: 'listed' }]);
    });

    it("never persists the observer's own probe key from a peer listing", async () => {
        const r = recorder();
        const withOwnKeyGraph: CrawlFetcher = async (host) => {
            const graph: Record<string, RawCrawl> = {
                seed: {
                    thisNode: server('S'),
                    peers: [{ publicKey: 'OWN', ip: null, port: null, completeLedgers: null, version: null }],
                },
            };
            const node = graph[host];
            return node ? { ok: true, node, peerPort: 51235 } : { ok: false, reason: 'error' };
        };
        const task = createCrawlTask({
            ...baseDeps(r, withOwnKeyGraph),
            nodeAdmission: createNodeAdmission({
                loadKnownNodeKeys: async () => [],
                ownNodeKeys: ['OWN'],
                now,
                stagingTtlMs: 600_000,
            }),
        });

        await task.run(ctx);
        await task.run(ctx);

        for (const listings of r.peerListings) {
            expect(listings).toEqual([{ sourceNodePublicKey: 'S', listedNodePublicKeys: [], observedAt: now() }]);
        }
    });

    it('throws a tagged store error when the crawl run cannot be closed', async () => {
        const r = recorder();
        class TaggedCloseError extends Error {
            readonly _tag = 'CrawlRunNotOpen' as const;
        }
        const error = new TaggedCloseError('not open');
        r.store.endCrawl = async () => Result.err(error);
        const task = createCrawlTask(baseDeps(r, seedGraph));

        await expect(task.run(ctx)).rejects.toMatchObject({ _tag: 'CrawlRunNotOpen' });
        expect(r.calls).toEqual(['start']);
    });

    it('throws a tagged store error and closes the crawl as error when observations cannot be recorded', async () => {
        const r = recorder();
        class TaggedRecordError extends Error {
            readonly _tag = 'PostgresOperationFailed' as const;
        }
        r.store.recordNodeObservations = async () => Result.err(new TaggedRecordError('record failed'));
        const task = createCrawlTask(baseDeps(r, seedGraph));

        await expect(task.run(ctx)).rejects.toMatchObject({ _tag: 'PostgresOperationFailed' });
        expect(r.calls).toEqual(['start', 'end:error']);
    });

    it('logs a failed cleanup close without masking the original crawl failure', async () => {
        const r = recorder();
        const logs = recordingLogger();
        class TaggedCloseError extends Error {
            readonly _tag = 'PostgresOperationFailed' as const;
        }
        r.store.endCrawl = async (args) => {
            r.calls.push(`end:${args.result}`);
            return Result.err(new TaggedCloseError('close failed'));
        };
        const task = createCrawlTask({
            ...baseDeps(r, async () => {
                throw new Error('crawl failed');
            }),
            logger: logs.logger,
        });

        await expect(task.run(ctx)).rejects.toThrow('crawl failed');

        expect(r.calls).toEqual(['start', 'end:error']);
        expect(logs.errors).toHaveLength(1);
        expect(logs.errors[0]).toMatchObject({
            module: 'crawler',
            data: { originalErrorName: 'Error' },
        });
        expect(logs.errors[0]?.err).toBeInstanceOf(TaggedCloseError);
    });
});
