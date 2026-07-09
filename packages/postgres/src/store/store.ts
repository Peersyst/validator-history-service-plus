import type { PersistFactBatch } from '@vhs-plus/facts';
import { sql } from 'drizzle-orm';
import { createPostgresAmendmentStore, type PostgresAmendmentStore } from './amendments.ts';
import { createPostgresCompactionStore, type PostgresCompactionStore } from './compaction.ts';
import { createPostgresCrawlStore, type PostgresCrawlStore } from './crawl.ts';
import { createPostgresGeoStore, type PostgresGeoStore } from './geo.ts';
import { createPostgresIdentityStore, type PostgresIdentityStore } from './identity.ts';
import { createPostgresLedgerBackfillStore, type PostgresLedgerBackfillStore } from './ledger-backfill.ts';
import { createPostgresProbeStore, type PostgresProbeStore } from './probe.ts';
import { createPostgresRetentionStore, type PostgresRetentionStore } from './retention.ts';
import { createPostgresStreamStore, type PostgresStreamStore } from './stream.ts';
import { createPostgresUnlStore, type PostgresUnlStore } from './unl.ts';
import { assertSupportedPostgresVersion, createDb, type CreateDbOptions } from '../db.ts';
import { createPersistFactBatch } from '../fact-persistence.ts';

/** Default raw `node_probe` hot window (1 hour) when the caller does not pass one. */
const DEFAULT_PROBE_HOT_WINDOW_MS = 3_600_000;

/** Options for constructing the app-facing Postgres store. */
export interface CreatePostgresStoreOptions extends CreateDbOptions {
    /** Raw `node_probe` hot window in ms, threaded into the fact-persistence admission guard and the probe drop. */
    readonly probeHotWindowMs?: number;
    /** Injected clock for validation diagnostics and probe admission/drop boundaries. */
    readonly now?: () => Date;
}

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
    readonly ledgerBackfill: PostgresLedgerBackfillStore;
    readonly geo: PostgresGeoStore;
    readonly probe: PostgresProbeStore;
    readonly compaction: PostgresCompactionStore;
    readonly retention: PostgresRetentionStore;
    close(): Promise<void>;
}

/** Construct an {@link ObserverStore} backed by a lazy Postgres connection pool for the given URL. */
export function createPostgresStore(connectionString: string, opts: CreatePostgresStoreOptions = {}): ObserverStore {
    const { db, close } = createDb(connectionString, opts);
    const now = opts.now ?? (() => new Date());
    const probeHotWindowMs = opts.probeHotWindowMs ?? DEFAULT_PROBE_HOT_WINDOW_MS;

    return {
        // Force the lazy pool to open a connection so startup fails fast on an unreachable DB.
        async ping() {
            const result = await db.execute(sql`select current_setting('server_version_num') as server_version_num`);
            const [row] = result.rows as unknown as ReadonlyArray<{ readonly server_version_num?: unknown }>;
            assertSupportedPostgresVersion(row?.server_version_num);
        },
        persistFactBatch: createPersistFactBatch(db, { now, probeHotWindowMs }),
        crawl: createPostgresCrawlStore(db),
        streams: createPostgresStreamStore(db),
        unl: createPostgresUnlStore(db),
        amendments: createPostgresAmendmentStore(db),
        identity: createPostgresIdentityStore(db),
        ledgerBackfill: createPostgresLedgerBackfillStore(db),
        geo: createPostgresGeoStore(db),
        probe: createPostgresProbeStore(db),
        compaction: createPostgresCompactionStore(db, now),
        retention: createPostgresRetentionStore(db),
        close,
    };
}
