import type { NodeGeoObservation, NodePublicKey, Result } from '@vhs-plus/domain';

/**
 * Geo-store failure surfaced by the geo refresh worker. The worker only logs and emits a diagnostic
 * for it, never branching on a specific outcome, so a generic Error is all this worker interface needs.
 */
export type GeoStoreError = Error;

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
