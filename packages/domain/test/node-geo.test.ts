import { describe, expect, it } from '@jest/globals';
import { decideNodeGeoChange, GEO_COORD_EPSILON, type NodeGeoLatest, type NodeGeoObservation } from '../src/index.ts';

const key = 'N1' as NodeGeoObservation['nodePublicKey'];
const at = new Date('2026-06-01T00:00:00.000Z');

function observation(over: Partial<NodeGeoObservation> = {}): NodeGeoObservation {
    return {
        nodePublicKey: key,
        observedAt: at,
        ip: '203.0.113.5',
        lat: 40.0,
        lon: -74.0,
        country: 'United States',
        countryCode: 'US',
        region: 'New Jersey',
        regionCode: 'NJ',
        ...over,
    };
}

function latest(over: Partial<NonNullable<NodeGeoLatest>> = {}): NodeGeoLatest {
    const { ip, lat, lon, country, countryCode, region, regionCode } = observation();
    return { ip, lat, lon, country, countryCode, region, regionCode, ...over };
}

describe('decideNodeGeoChange', () => {
    it('(a) appends when there is no latest row', () => {
        expect(decideNodeGeoChange(null, observation())).toEqual({ append: true });
    });

    it('(b) does not append for identical fields', () => {
        expect(decideNodeGeoChange(latest(), observation())).toEqual({ append: false });
    });

    it('(c) appends when a coordinate drifts beyond epsilon', () => {
        const observed = observation({ lat: 40.0 + GEO_COORD_EPSILON * 2 });
        expect(decideNodeGeoChange(latest(), observed)).toEqual({ append: true });
    });

    it('(d) does not append for coordinate drift within epsilon when everything else is equal', () => {
        const observed = observation({ lat: 40.0 + GEO_COORD_EPSILON / 2, lon: -74.0 + GEO_COORD_EPSILON / 2 });
        expect(decideNodeGeoChange(latest(), observed)).toEqual({ append: false });
    });

    it('(e) appends when country or region changed and coordinates are equal', () => {
        expect(decideNodeGeoChange(latest(), observation({ country: 'Canada' }))).toEqual({ append: true });
        expect(decideNodeGeoChange(latest(), observation({ countryCode: 'CA' }))).toEqual({ append: true });
        expect(decideNodeGeoChange(latest(), observation({ region: 'Ontario' }))).toEqual({ append: true });
        expect(decideNodeGeoChange(latest(), observation({ regionCode: 'ON' }))).toEqual({ append: true });
    });

    it('(f) appends when a geo field moves between null and non-null', () => {
        expect(decideNodeGeoChange(latest({ region: null }), observation())).toEqual({ append: true });
        expect(decideNodeGeoChange(latest(), observation({ region: null }))).toEqual({ append: true });
        expect(decideNodeGeoChange(latest({ country: null, countryCode: null }), observation())).toEqual({
            append: true,
        });
    });

    it('(g) appends when the ip changed even though every geo field is identical', () => {
        expect(decideNodeGeoChange(latest(), observation({ ip: '198.51.100.9' }))).toEqual({ append: true });
    });
});
