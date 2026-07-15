import { describe, expect, it } from '@jest/globals';
import { decideNodeEndpointChange, type NodeEndpointCurrent, type NodeEndpointObservation } from '../src/index.ts';

const key = 'N1' as NodeEndpointObservation['nodePublicKey'];
const at = new Date('2026-06-01T00:00:00.000Z');

function observed(over: Partial<NodeEndpointObservation> = {}): NodeEndpointObservation {
    return {
        nodePublicKey: key,
        observedAt: at,
        ip: '1.1.1.1',
        peerPort: 2459,
        ...over,
    };
}

const current = (ip: string, peerPort: number): NodeEndpointCurrent => ({ ip, peerPort });

describe('decideNodeEndpointChange', () => {
    it('returns an initial insert with no history for the first sighting', () => {
        expect(decideNodeEndpointChange(undefined, observed())).toEqual({ kind: 'initial' });
    });

    it('returns a refresh (no history) when ip and peer port are unchanged', () => {
        expect(decideNodeEndpointChange(current('1.1.1.1', 2459), observed())).toEqual({ kind: 'refresh' });
    });

    it('returns a change carrying the exact previous values when the ip moves', () => {
        expect(decideNodeEndpointChange(current('1.1.1.1', 2459), observed({ ip: '2.2.2.2' }))).toEqual({
            kind: 'changed',
            previousIp: '1.1.1.1',
            previousPeerPort: 2459,
        });
    });

    it('returns a change carrying the exact previous values when only the peer port moves', () => {
        expect(decideNodeEndpointChange(current('1.1.1.1', 2459), observed({ peerPort: 51235 }))).toEqual({
            kind: 'changed',
            previousIp: '1.1.1.1',
            previousPeerPort: 2459,
        });
    });

    it('returns a change when both ip and peer port move', () => {
        expect(
            decideNodeEndpointChange(current('1.1.1.1', 2459), observed({ ip: '2.2.2.2', peerPort: 51235 })),
        ).toEqual({
            kind: 'changed',
            previousIp: '1.1.1.1',
            previousPeerPort: 2459,
        });
    });
});
