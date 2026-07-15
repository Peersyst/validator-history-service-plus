import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import type { ErrorLogFields, Logger } from '../../../src/runtime/logger.ts';
import {
    createSigningKeySeedComponent,
    type SigningKeySeedCache,
    type SigningKeySeedStore,
} from '../../../src/workers/identity/seed.ts';
import type { SigningKeyResolverSnapshotRow } from '../../../src/workers/identity/signing-key.ts';
import { silentLogger } from '../../support/logger.ts';

const row: SigningKeyResolverSnapshotRow = {
    signingKey: null,
    masterKey: 'master-key',
    seq: 1,
    domain: null,
    revoked: true,
    manifestHex: 'AA',
};

function recordingLogger(): { readonly logger: Logger; readonly warns: ErrorLogFields[] } {
    const warns: ErrorLogFields[] = [];
    return {
        logger: {
            debug() {},
            info() {},
            warn(fields) {
                warns.push(fields);
            },
            error() {},
        },
        warns,
    };
}

function okStore(rows: readonly SigningKeyResolverSnapshotRow[]): SigningKeySeedStore {
    return { loadSigningKeyResolverSnapshot: async () => Result.ok(rows) };
}

describe('createSigningKeySeedComponent', () => {
    it('throws the load error to abort boot when the snapshot read fails', async () => {
        const error = new Error('snapshot load failed');
        const store: SigningKeySeedStore = { loadSigningKeyResolverSnapshot: async () => Result.err(error) };
        let seeded = false;
        const cache: SigningKeySeedCache = {
            seed: () => {
                seeded = true;
                return 0;
            },
        };
        const component = createSigningKeySeedComponent({ store, cache, logger: silentLogger });

        await expect(component.start()).rejects.toBe(error);
        // A failed load must not warm the cache with partial or empty state.
        expect(seeded).toBe(false);
    });

    it('warns with the discard count when seed drops unparseable rows', async () => {
        const logs = recordingLogger();
        let seededRows: readonly SigningKeyResolverSnapshotRow[] | undefined;
        const cache: SigningKeySeedCache = {
            seed: (rows) => {
                seededRows = rows;
                return 2;
            },
        };
        const component = createSigningKeySeedComponent({ store: okStore([row]), cache, logger: logs.logger });

        await component.start();

        expect(seededRows).toEqual([row]);
        expect(logs.warns).toEqual([
            expect.objectContaining({ module: 'signing-key-cache-seed', data: { discarded: 2 } }),
        ]);
    });

    it('warms silently when every snapshot row parses', async () => {
        const logs = recordingLogger();
        const cache: SigningKeySeedCache = { seed: () => 0 };
        const component = createSigningKeySeedComponent({ store: okStore([row]), cache, logger: logs.logger });

        await component.start();

        expect(logs.warns).toHaveLength(0);
    });
});
