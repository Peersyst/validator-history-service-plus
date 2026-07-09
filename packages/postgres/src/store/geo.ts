import { Result, type NodeGeoObservation, type NodePublicKey } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { ObserverStoreError } from '../errors.ts';
import { loadGeoTargets, markGeoChecked, type GeoTarget } from '../repositories/endpoints.ts';
import { recordNodeGeo } from '../repositories/nodes.ts';
import { runOp } from './op.ts';

/** The geo-facing Postgres write surface. Geo changelog writes are transactional and not queued. */
export interface PostgresGeoStore {
    loadGeoTargets(args: {
        readonly stalenessCutoff: Date;
        readonly recencyCutoff: Date;
    }): Promise<Result<readonly GeoTarget[], ObserverStoreError>>;
    recordNodeGeo(observation: NodeGeoObservation): Promise<Result<void, ObserverStoreError>>;
    markGeoChecked(args: {
        readonly nodePublicKey: NodePublicKey;
        readonly checkedAt: Date;
    }): Promise<Result<void, ObserverStoreError>>;
}

/** Build the concrete Postgres adapter for the geo worker seam. */
export function createPostgresGeoStore(db: Db): PostgresGeoStore {
    return {
        loadGeoTargets(args) {
            return runOp('loadGeoTargets', () => loadGeoTargets(db, args));
        },
        recordNodeGeo(observation) {
            return runOp('recordNodeGeo', () => recordNodeGeo(db, observation));
        },
        markGeoChecked(args) {
            return runOp('markGeoChecked', () => markGeoChecked(db, args));
        },
    };
}
