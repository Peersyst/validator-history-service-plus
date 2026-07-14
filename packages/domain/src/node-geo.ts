// Domain-only rule for the node GeoIP changelog. The geo worker resolves a reading, this module
// decides whether it is a change worth appending, and the store owns the persisted rows. IO-free.
import type { NodePublicKey } from './values/node-public-key.ts';

/**
 * One GeoIP reading resolved by a periodic lookup against a node's current crawled endpoint IP. Keys on
 * canonical `NodePublicKey`, never validator identity. `ip` is the crawled IP the reading was resolved
 * from: connection context, never identity. The adapter is responsible for never producing an observation
 * without `lat`/`lon` (the persisted columns are not null). `country`/`region` fields are null when GeoIP
 * did not resolve them.
 */
export interface NodeGeoObservation {
    readonly nodePublicKey: NodePublicKey;
    readonly observedAt: Date;
    readonly ip: string;
    readonly lat: number;
    readonly lon: number;
    readonly country: string | null;
    readonly countryCode: string | null;
    readonly region: string | null;
    readonly regionCode: string | null;
}

/** The latest persisted geo row for a node without its key and time, or null when the node has none. */
export type NodeGeoLatest = Omit<NodeGeoObservation, 'nodePublicKey' | 'observedAt'> | null;

/**
 * Coordinate epsilon in degrees (~11 m at the equator). GeoIP can return slightly different floats
 * for the same place across lookups, so coordinate drift within this bound is floating noise, not a
 * change, and must not append a spurious row.
 */
export const GEO_COORD_EPSILON = 1e-4;

/**
 * Decide whether a geo reading appends a new changelog row. Appends when there is no latest row, when
 * the source `ip` differs (an IP move is a new row even when the resolved location is identical), when
 * any country or region field differs (strict null-safe equality), or when either coordinate drifts
 * beyond `GEO_COORD_EPSILON`. Identical fields and sub-epsilon coordinate noise do not append.
 */
export function decideNodeGeoChange(latest: NodeGeoLatest, observed: NodeGeoObservation): { readonly append: boolean } {
    if (latest === null) {
        return { append: true };
    }
    if (latest.ip !== observed.ip) {
        return { append: true };
    }
    if (
        latest.country !== observed.country ||
        latest.countryCode !== observed.countryCode ||
        latest.region !== observed.region ||
        latest.regionCode !== observed.regionCode
    ) {
        return { append: true };
    }
    if (
        Math.abs(latest.lat - observed.lat) > GEO_COORD_EPSILON ||
        Math.abs(latest.lon - observed.lon) > GEO_COORD_EPSILON
    ) {
        return { append: true };
    }
    return { append: false };
}
