import type { Result } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { ObserverStoreError } from '../errors.ts';
import { loadGeoTargets, type GeoTarget } from '../repositories/endpoints.ts';
import {
    applyNodeGeoLookupResult,
    type ApplyNodeGeoLookupResult,
    type ApplyNodeGeoLookupResultArgs,
} from '../repositories/nodes.ts';
import { runOp } from './op.ts';

/** The geo-facing Postgres write surface. Geo changelog writes are transactional and not queued. */
export interface PostgresGeoStore {
    loadGeoTargets(args: {
        readonly stalenessCutoff: Date;
        readonly recencyCutoff: Date;
    }): Promise<Result<readonly GeoTarget[], ObserverStoreError>>;
    applyGeoLookupResult(
        args: ApplyNodeGeoLookupResultArgs,
    ): Promise<Result<ApplyNodeGeoLookupResult, ObserverStoreError>>;
}

/** Build the concrete Postgres adapter for the geo worker seam. */
export function createPostgresGeoStore(db: Db): PostgresGeoStore {
    return {
        loadGeoTargets(args) {
            return runOp('loadGeoTargets', () => loadGeoTargets(db, args));
        },
        applyGeoLookupResult(args) {
            return runOp('applyGeoLookupResult', () => applyNodeGeoLookupResult(db, args));
        },
    };
}
