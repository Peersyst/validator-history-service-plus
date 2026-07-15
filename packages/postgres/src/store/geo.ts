import type { Result } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { PostgresOperationFailedError } from '../errors.ts';
import { loadGeoTargets, type GeoTarget } from '../repositories/endpoints.ts';
import {
    applyNodeGeoLookupResult,
    type ApplyNodeGeoLookupResult,
    type ApplyNodeGeoLookupResultArgs,
} from '../repositories/node-geo.ts';
import { runOp } from './op.ts';

/** The geo-facing Postgres write surface. Geo changelog writes are transactional and not queued. */
export interface PostgresGeoStore {
    loadGeoTargets(args: {
        readonly stalenessCutoff: Date;
        readonly recencyCutoff: Date;
    }): Promise<Result<readonly GeoTarget[], PostgresOperationFailedError>>;
    applyGeoLookupResult(
        args: ApplyNodeGeoLookupResultArgs,
    ): Promise<Result<ApplyNodeGeoLookupResult, PostgresOperationFailedError>>;
}

/** Build the concrete Postgres adapter for the geo worker's store interface. */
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
