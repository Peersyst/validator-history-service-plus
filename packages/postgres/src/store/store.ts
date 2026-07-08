import type { PersistFactBatch } from '@vhs-plus/facts';
import { sql } from 'drizzle-orm';
import { createPostgresAmendmentStore, type PostgresAmendmentStore } from './amendments.ts';
import { createPostgresCompactionStore, type PostgresCompactionStore } from './compaction.ts';
import { createPostgresCrawlStore, type PostgresCrawlStore } from './crawl.ts';
import { createPostgresIdentityStore, type PostgresIdentityStore } from './identity.ts';
import { createPostgresStreamStore, type PostgresStreamStore } from './stream.ts';
import { createPostgresUnlStore, type PostgresUnlStore } from './unl.ts';
import { createDb, type CreateDbOptions } from '../db.ts';
import { createPersistFactBatch } from '../fact-persistence.ts';

/** Options for constructing the app-facing Postgres store. */
export type CreatePostgresStoreOptions = CreateDbOptions;

/**
 * The app-facing Postgres module. It exposes lifecycle methods plus the narrow persistence
 * seams used by the observer: queued facts, crawl writes, and stream session writes.
 */
export interface ObserverStore {
    ping(): Promise<void>;
    readonly persistFactBatch: PersistFactBatch;
    readonly crawl: PostgresCrawlStore;
    readonly streams: PostgresStreamStore;
    readonly unl: PostgresUnlStore;
    readonly amendments: PostgresAmendmentStore;
    readonly identity: PostgresIdentityStore;
    readonly compaction: PostgresCompactionStore;
    close(): Promise<void>;
}

/** Construct an {@link ObserverStore} backed by a lazy Postgres connection pool for the given URL. */
export function createPostgresStore(connectionString: string, opts: CreatePostgresStoreOptions = {}): ObserverStore {
    const { db, close } = createDb(connectionString, opts);

    return {
        // Force the lazy pool to open a connection so startup fails fast on an unreachable DB.
        async ping() {
            await db.execute(sql`select 1`);
        },
        persistFactBatch: createPersistFactBatch(db),
        crawl: createPostgresCrawlStore(db),
        streams: createPostgresStreamStore(db),
        unl: createPostgresUnlStore(db),
        amendments: createPostgresAmendmentStore(db),
        identity: createPostgresIdentityStore(db),
        compaction: createPostgresCompactionStore(db),
        close,
    };
}
