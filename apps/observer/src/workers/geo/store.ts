import type { NodeGeoObservation, NodePublicKey, Result } from '@vhs-plus/domain';
import type { ObserverStoreError } from '@vhs-plus/postgres';

/**
 * Tagged geo-store failure surfaced by the geo refresh worker. The tag is narrowed to the store's own
 * error union (type-only, in the allowed dependency direction) so a tag rename in packages/postgres
 * fails compilation at the worker boundary instead of silently misrouting the diagnostic.
 */
export type GeoStoreError = Error & { readonly _tag: ObserverStoreError['_tag'] };

/** Result of applying a lookup result to the endpoint that was actually looked up. */
export type ApplyGeoLookupResult = { readonly kind: 'applied' } | { readonly kind: 'stale-target' };

/**
 * The store surface the geo worker uses. Cutoffs are computed in the worker from injected `now`,
 * `stalenessDays`, and `recencyMs`, matching the resolved facade signature. Applying a lookup result is
 * atomic: a successful reading and its backoff stamp commit together only while the current endpoint
 * still matches the IP that was looked up.
 */
export interface GeoStore {
    loadGeoTargets(args: {
        readonly stalenessCutoff: Date;
        readonly recencyCutoff: Date;
    }): Promise<Result<readonly { readonly nodePublicKey: NodePublicKey; readonly ip: string }[], GeoStoreError>>;
    applyGeoLookupResult(args: {
        readonly nodePublicKey: NodePublicKey;
        readonly expectedIp: string;
        readonly checkedAt: Date;
        readonly reading: Omit<NodeGeoObservation, 'nodePublicKey' | 'observedAt' | 'ip'> | null;
    }): Promise<Result<ApplyGeoLookupResult, GeoStoreError>>;
}
