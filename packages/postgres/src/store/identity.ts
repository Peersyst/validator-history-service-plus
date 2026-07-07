import { Result } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import { PostgresOperationFailedError, type ObserverStoreError } from '../errors.ts';
import { loadSigningKeyResolverSnapshot, type SigningKeyResolverSnapshotRow } from '../repositories/validators.ts';

/** The validator-identity read surface. Boot-time snapshot reads that warm in-memory caches. */
export interface PostgresIdentityStore {
    loadSigningKeyResolverSnapshot(): Promise<Result<readonly SigningKeyResolverSnapshotRow[], ObserverStoreError>>;
}

/** Build the concrete Postgres adapter for validator-identity cache warm-up reads. */
export function createPostgresIdentityStore(db: Db): PostgresIdentityStore {
    return {
        async loadSigningKeyResolverSnapshot() {
            try {
                return Result.ok(await loadSigningKeyResolverSnapshot(db));
            } catch (cause: unknown) {
                return Result.err(
                    new PostgresOperationFailedError({ operation: 'loadSigningKeyResolverSnapshot', cause }),
                );
            }
        },
    };
}
