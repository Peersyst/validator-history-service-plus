import { describe, expect, it } from '@jest/globals';
import type { NodePublicKey } from '@vhs-plus/domain';
import type { StreamEndpointAdvertisement, StreamEndpointCandidate } from '@vhs-plus/xrpl';
import { createStreamCandidateRegistry } from '../../../src/workers/streams/registry.ts';

function candidate(
    node: string,
    ip: string,
    source: StreamEndpointCandidate['source'] = 'listed',
    advertisedEndpoints?: readonly StreamEndpointAdvertisement[],
): StreamEndpointCandidate {
    return { nodePublicKey: node as NodePublicKey, ip, source, advertisedEndpoints };
}

describe('stream candidate registry', () => {
    it('throws on a duplicate node key in one snapshot: the crawl producer owns the per-node fold', () => {
        const registry = createStreamCandidateRegistry();

        expect(() =>
            registry.applyCrawlSnapshot([
                candidate('N1', '203.0.113.1', 'direct'),
                candidate('N1', '203.0.113.2', 'listed'), // producer must have folded this away already
            ]),
        ).toThrow(/duplicate stream candidate for node key N1/);
    });

    it('stores one candidate per node key from a deduplicated snapshot', () => {
        const registry = createStreamCandidateRegistry();

        registry.applyCrawlSnapshot([
            candidate('N1', '203.0.113.1', 'direct'),
            candidate('N2', '203.0.113.5', 'listed'),
        ]);

        const byKey = new Map(registry.snapshot().map((c) => [c.nodePublicKey as string, c]));
        expect(byKey.size).toBe(2);
        expect(byKey.get('N1')).toEqual(candidate('N1', '203.0.113.1', 'direct'));
        expect(byKey.get('N2')).toEqual(candidate('N2', '203.0.113.5', 'listed'));
    });

    it('a later successful snapshot replaces the preferred ip', () => {
        const registry = createStreamCandidateRegistry();

        registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1', 'direct')]);
        registry.applyCrawlSnapshot([candidate('N1', '203.0.113.9', 'listed')]);

        expect(registry.snapshot()).toEqual([candidate('N1', '203.0.113.9', 'listed')]);
    });

    it('preserves direct endpoint advertisements unchanged', () => {
        const registry = createStreamCandidateRegistry();
        const advertisedEndpoints = [
            { scheme: 'wss', port: 443 },
            { scheme: 'ws', port: 6006 },
        ] as const;
        const direct = candidate('N1', '203.0.113.1', 'direct', advertisedEndpoints);

        registry.applyCrawlSnapshot([direct]);

        expect(registry.snapshot()).toEqual([direct]);
        expect(registry.snapshot()[0]?.advertisedEndpoints).toBe(advertisedEndpoints);
    });

    it('retains a candidate through two consecutive missed snapshots and drops it on the third', () => {
        const registry = createStreamCandidateRegistry();
        registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

        registry.applyCrawlSnapshot([]);
        registry.applyCrawlSnapshot([]);
        expect(registry.snapshot()).toHaveLength(1);

        registry.applyCrawlSnapshot([]);
        expect(registry.snapshot()).toEqual([]);
    });

    it('resets the miss counter when the candidate reappears', () => {
        const registry = createStreamCandidateRegistry();
        registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

        registry.applyCrawlSnapshot([]);
        registry.applyCrawlSnapshot([]);
        registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);
        registry.applyCrawlSnapshot([]);
        registry.applyCrawlSnapshot([]);

        expect(registry.snapshot()).toHaveLength(1);
    });
});
