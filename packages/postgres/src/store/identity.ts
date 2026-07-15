import { Result } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { PostgresOperationFailedError } from '../errors.ts';
import { loadSigningKeyResolverSnapshot, type SigningKeyResolverSnapshotRow } from '../repositories/manifests.ts';
import { runOp } from './op.ts';

/** The validator-identity read surface. Boot-time snapshot reads that warm in-memory caches. */
export interface PostgresIdentityStore {
    loadSigningKeyResolverSnapshot(): Promise<
        Result<readonly SigningKeyResolverSnapshotRow[], PostgresOperationFailedError>
    >;
}

/** Build the concrete Postgres adapter for validator-identity cache warm-up reads. */
export function createPostgresIdentityStore(db: Db): PostgresIdentityStore {
    return {
        loadSigningKeyResolverSnapshot() {
            return runOp('loadSigningKeyResolverSnapshot', () => loadSigningKeyResolverSnapshot(db));
        },
    };
}
