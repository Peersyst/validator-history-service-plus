import type { Result } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { PostgresOperationFailedError } from '../errors.ts';
import { loadProbeTargets, type ProbeTarget } from '../repositories/endpoints.ts';
import { runOp } from './op.ts';

/** The probe-facing Postgres read surface: recently-seen direct node endpoints to dial. */
export interface PostgresProbeStore {
    loadProbeTargets(args: {
        readonly recencyCutoff: Date;
    }): Promise<Result<readonly ProbeTarget[], PostgresOperationFailedError>>;
}

/** Build the concrete Postgres adapter for the probe supervisor's store interface. */
export function createPostgresProbeStore(db: Db): PostgresProbeStore {
    return {
        loadProbeTargets(args) {
            return runOp('loadProbeTargets', () => loadProbeTargets(db, args));
        },
    };
}
