import { Result } from '@vhs-plus/domain';
import type { Component } from '../../runtime/lifecycle.ts';
import type { Logger } from '../../runtime/logger.ts';
import type { SigningKeyResolverSnapshotRow } from './signing-key.ts';

/** Boot-time snapshot read the seed warms from: the persisted resolver rows or a tagged store failure. */
export interface SigningKeySeedStore {
    loadSigningKeyResolverSnapshot(): Promise<Result<readonly SigningKeyResolverSnapshotRow[], Error>>;
}

/** The cache interface the seed warms: apply the snapshot, returning the count of unparseable rows dropped. */
export interface SigningKeySeedCache {
    seed(rows: readonly SigningKeyResolverSnapshotRow[]): number;
}

export interface SigningKeySeedDeps {
    readonly store: SigningKeySeedStore;
    readonly cache: SigningKeySeedCache;
    readonly logger: Logger;
}

/**
 * Boot component that warms the signing-key resolver cache from its persisted snapshot before stream
 * subscription starts attributing validations. A load failure throws to abort boot: without its fence
 * state the cache would silently mis-attribute a replayed older manifest. seed() leaves the discard
 * policy to its caller, so a non-zero unparseable-row count is warned here (a corrupt historical row
 * must be visible) rather than thrown, which would boot-loop the process.
 */
export function createSigningKeySeedComponent(deps: SigningKeySeedDeps): Component {
    return {
        name: 'signing-key-cache-seed',
        start: async () => {
            const snapshot = await deps.store.loadSigningKeyResolverSnapshot();
            if (Result.isError(snapshot)) {
                throw snapshot.error;
            }
            const discarded = deps.cache.seed(snapshot.value);
            if (discarded > 0) {
                deps.logger.warn(
                    { module: 'signing-key-cache-seed', data: { discarded } },
                    'discarded unparseable signing-key resolver snapshot rows during seed',
                );
            }
        },
        stop: async () => {},
    };
}
