import { describe, it, expect } from '@jest/globals';
import type { NodePublicKey } from '@vhs-plus/domain';
import type { CrawlData } from '@vhs-plus/xrpl';
import { createNodeAdmission, type NodeAdmissionDeps } from '../../../src/workers/crawl/node-admission.ts';

const key = (raw: string): NodePublicKey => raw as NodePublicKey;

function crawlData(partial: Partial<CrawlData>): CrawlData {
    return {
        observations: [],
        peerListings: [],
        nodesDiscovered: 0,
        result: 'success',
        failedFetches: 0,
        streamCandidates: [],
        directEndpoints: [],
        ...partial,
    };
}

function listing(source: string, listed: readonly string[], observedAt = new Date('2026-05-01T00:00:00.000Z')) {
    return {
        sourceNodePublicKey: key(source),
        listedNodePublicKeys: listed.map(key),
        observedAt,
    };
}

function listedObservation(publicKey: string, observedAt = new Date('2026-05-01T00:00:00.000Z')) {
    return { nodePublicKey: key(publicKey), observedAt, direct: false, version: '2.0.0' };
}

function admissionDeps(over: Partial<NodeAdmissionDeps> = {}): NodeAdmissionDeps {
    return {
        loadKnownNodeKeys: async () => [],
        ownNodeKeys: [],
        now: () => new Date('2026-05-01T00:00:00.000Z'),
        stagingTtlMs: 600_000,
        ...over,
    };
}

describe('createNodeAdmission', () => {
    it('defers a first-sighting listed-only key from observations, listings, and stream candidates', async () => {
        const admission = createNodeAdmission(admissionDeps());

        const result = await admission.filterCrawlData(
            crawlData({
                observations: [listedObservation('P')],
                peerListings: [listing('S', ['P'])],
                streamCandidates: [{ nodePublicKey: key('P'), ip: '45.55.10.7', source: 'listed' }],
            }),
        );

        expect(result.deferredKeys).toBe(1);
        expect(result.data.observations).toEqual([]);
        expect(result.data.peerListings).toEqual([listing('S', [])]);
        expect(result.data.streamCandidates).toEqual([]);
    });

    it('admits a direct key immediately and keeps its listing and candidate rows', async () => {
        const admission = createNodeAdmission(admissionDeps());
        const direct = { nodePublicKey: key('D'), observedAt: new Date('2026-05-01T00:00:00.000Z'), direct: true };

        const result = await admission.filterCrawlData(
            crawlData({
                observations: [direct],
                peerListings: [listing('S', ['D'])],
                streamCandidates: [{ nodePublicKey: key('D'), ip: '45.55.10.7', source: 'direct' }],
            }),
        );

        expect(result.deferredKeys).toBe(0);
        expect(result.data.observations).toEqual([direct]);
        expect(result.data.peerListings).toEqual([listing('S', ['D'])]);
        expect(result.data.streamCandidates).toHaveLength(1);
    });

    it('admits a listed-only key on its second crawl sighting', async () => {
        const admission = createNodeAdmission(admissionDeps());

        const first = await admission.filterCrawlData(crawlData({ peerListings: [listing('S', ['P'])] }));
        const second = await admission.filterCrawlData(crawlData({ peerListings: [listing('S', ['P'])] }));

        expect(first.data.peerListings).toEqual([listing('S', [])]);
        expect(second.deferredKeys).toBe(0);
        expect(second.data.peerListings).toEqual([listing('S', ['P'])]);
    });

    it('admits a listed-only key corroborated by two sources in one crawl', async () => {
        const admission = createNodeAdmission(admissionDeps());

        const result = await admission.filterCrawlData(
            crawlData({ peerListings: [listing('S1', ['P']), listing('S2', ['P'])] }),
        );

        expect(result.deferredKeys).toBe(0);
        expect(result.data.peerListings).toEqual([listing('S1', ['P']), listing('S2', ['P'])]);
    });

    it("never admits the observer's own key, even when corroborated and recurring", async () => {
        const admission = createNodeAdmission(admissionDeps({ ownNodeKeys: ['OWN'] }));

        const first = await admission.filterCrawlData(
            crawlData({ peerListings: [listing('S1', ['OWN']), listing('S2', ['OWN'])] }),
        );
        const second = await admission.filterCrawlData(crawlData({ peerListings: [listing('S1', ['OWN'])] }));

        expect(first.droppedOwnKeys).toBe(1);
        expect(first.data.peerListings).toEqual([listing('S1', []), listing('S2', [])]);
        expect(second.data.peerListings).toEqual([listing('S1', [])]);
    });

    it('seeds already-anchored keys once so a restart does not re-defer known keys', async () => {
        let loads = 0;
        const admission = createNodeAdmission(
            admissionDeps({
                loadKnownNodeKeys: async () => {
                    loads += 1;
                    return ['P'];
                },
            }),
        );

        const first = await admission.filterCrawlData(crawlData({ peerListings: [listing('S', ['P'])] }));
        await admission.filterCrawlData(crawlData({ peerListings: [listing('S', ['P'])] }));

        expect(first.deferredKeys).toBe(0);
        expect(first.data.peerListings).toEqual([listing('S', ['P'])]);
        expect(loads).toBe(1);
    });

    it('retries the seed after a failed first load', async () => {
        let loads = 0;
        const admission = createNodeAdmission(
            admissionDeps({
                loadKnownNodeKeys: async () => {
                    loads += 1;
                    if (loads === 1) {
                        throw new Error('db unavailable');
                    }
                    return ['P'];
                },
            }),
        );

        await expect(admission.filterCrawlData(crawlData({}))).rejects.toThrow('db unavailable');
        const second = await admission.filterCrawlData(crawlData({ peerListings: [listing('S', ['P'])] }));

        expect(second.data.peerListings).toEqual([listing('S', ['P'])]);
        expect(loads).toBe(2);
    });

    it('forgets a staged sighting older than the TTL, so a re-listing far later defers again', async () => {
        let nowMs = Date.parse('2026-05-01T00:00:00.000Z');
        const admission = createNodeAdmission(
            admissionDeps({
                now: () => new Date(nowMs),
                stagingTtlMs: 600_000,
            }),
        );

        const first = await admission.filterCrawlData(crawlData({ peerListings: [listing('S', ['P'])] }));
        nowMs += 600_001;
        const second = await admission.filterCrawlData(crawlData({ peerListings: [listing('S', ['P'])] }));

        expect(first.deferredKeys).toBe(1);
        expect(second.deferredKeys).toBe(1);
        expect(second.data.peerListings).toEqual([listing('S', [])]);
    });

    it('keeps a staged sighting alive within the TTL across a gap crawl', async () => {
        let nowMs = Date.parse('2026-05-01T00:00:00.000Z');
        const admission = createNodeAdmission(
            admissionDeps({
                now: () => new Date(nowMs),
                stagingTtlMs: 600_000,
            }),
        );

        await admission.filterCrawlData(crawlData({ peerListings: [listing('S', ['P'])] }));
        nowMs += 120_000;
        await admission.filterCrawlData(crawlData({ peerListings: [listing('S', [])] }));
        nowMs += 120_000;
        const third = await admission.filterCrawlData(crawlData({ peerListings: [listing('S', ['P'])] }));

        expect(third.deferredKeys).toBe(0);
        expect(third.data.peerListings).toEqual([listing('S', ['P'])]);
    });

    it('admits a formerly deferred key retroactively once seen direct', async () => {
        const admission = createNodeAdmission(admissionDeps());

        await admission.filterCrawlData(crawlData({ peerListings: [listing('S', ['P'])] }));
        const direct = { nodePublicKey: key('P'), observedAt: new Date('2026-05-01T00:02:00.000Z'), direct: true };
        const second = await admission.filterCrawlData(
            crawlData({ observations: [direct], peerListings: [listing('S', ['P'])] }),
        );

        expect(second.deferredKeys).toBe(0);
        expect(second.data.observations).toEqual([direct]);
        expect(second.data.peerListings).toEqual([listing('S', ['P'])]);
    });
});
