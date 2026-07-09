import type { NodeGeoObservation, NodePublicKey, Result } from '@vhs-plus/domain';
import type { ObserverStoreError } from '@vhs-plus/postgres';

/**
 * Tagged geo-store failure surfaced by the geo refresh worker. The tag is narrowed to the store's own
 * error union (type-only, in the allowed dependency direction) so a tag rename in packages/postgres
 * fails compilation at the worker boundary instead of silently misrouting the diagnostic.
 */
export type GeoStoreError = Error & { readonly _tag: ObserverStoreError['_tag'] };

/**
 * The store surface the geo worker uses. Cutoffs are computed in the worker from injected `now`,
 * `stalenessDays`, and `recencyMs`, matching the resolved facade signature: `node_geo` writes are the
 * changelog path (transactional, not queued), while `markGeoChecked` is the separate backoff stamp so a
 * no-change reading still records its check.
 */
export interface GeoStore {
    loadGeoTargets(args: {
        readonly stalenessCutoff: Date;
        readonly recencyCutoff: Date;
    }): Promise<Result<readonly { readonly nodePublicKey: NodePublicKey; readonly ip: string }[], GeoStoreError>>;
    recordNodeGeo(observation: NodeGeoObservation): Promise<Result<void, GeoStoreError>>;
    markGeoChecked(args: { readonly nodePublicKey: NodePublicKey; readonly checkedAt: Date }): Promise<Result<void, GeoStoreError>>;
}
