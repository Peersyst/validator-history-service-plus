import { describe, expect, it } from '@jest/globals';
import type { NodePublicKey } from '@vhs-plus/domain';
import type { StreamEndpointCandidate } from '@vhs-plus/xrpl';
import { createStreamCandidateRegistry } from '../../../src/workers/streams/registry.ts';

function candidate(
    node: string,
    ip: string,
    source: StreamEndpointCandidate['source'] = 'listed',
): StreamEndpointCandidate {
    return { nodePublicKey: node as NodePublicKey, ip, source };
}

describe('stream candidate registry', () => {
    it('keeps one candidate per node: direct wins over listed, latest sighting wins otherwise', () => {
        const registry = createStreamCandidateRegistry();

        registry.applyCrawlSnapshot([
            candidate('N1', '203.0.113.2', 'listed'),
            candidate('N1', '203.0.113.1', 'direct'),
            candidate('N1', '203.0.113.3', 'listed'), // must not downgrade the direct sighting
            candidate('N2', '203.0.113.4', 'listed'),
            candidate('N2', '203.0.113.5', 'listed'), // same strength: latest wins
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
