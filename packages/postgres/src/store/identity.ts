import { Result } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { ObserverStoreError } from '../errors.ts';
import { loadSigningKeyResolverSnapshot, type SigningKeyResolverSnapshotRow } from '../repositories/manifests.ts';
import { runStoreOp } from './run-store-op.ts';

/** The validator-identity read surface. Boot-time snapshot reads that warm in-memory caches. */
export interface PostgresIdentityStore {
    loadSigningKeyResolverSnapshot(): Promise<Result<readonly SigningKeyResolverSnapshotRow[], ObserverStoreError>>;
}

/** Build the concrete Postgres adapter for validator-identity cache warm-up reads. */
export function createPostgresIdentityStore(db: Db): PostgresIdentityStore {
    return {
        loadSigningKeyResolverSnapshot() {
            return runStoreOp('loadSigningKeyResolverSnapshot', () => loadSigningKeyResolverSnapshot(db));
        },
    };
}
