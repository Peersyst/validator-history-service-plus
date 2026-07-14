import type { PersistFactBatch } from '@vhs-plus/facts';
import { sql } from 'drizzle-orm';
import { createPostgresAmendmentStore, type PostgresAmendmentStore } from './amendments.ts';
import { createPostgresCompactionStore, type PostgresCompactionStore } from './compaction.ts';
import { createPostgresCrawlStore, type PostgresCrawlStore } from './crawl.ts';
import { createPostgresGeoStore, type PostgresGeoStore } from './geo.ts';
import { createPostgresIdentityStore, type PostgresIdentityStore } from './identity.ts';
import { createPostgresLedgerBackfillStore, type PostgresLedgerBackfillStore } from './ledger-backfill.ts';
import { createPostgresNegativeUnlStore, type PostgresNegativeUnlStore } from './negative-unl.ts';
import { closePoolWithinShutdown } from './pool-close.ts';
import { createPostgresProbeStore, type PostgresProbeStore } from './probe.ts';
import { createPostgresPublisherUnlStore, type PostgresPublisherUnlStore } from './publisher-unl.ts';
import { createPostgresRetentionStore, type PostgresRetentionStore } from './retention.ts';
import { SessionOpenBarrier } from './session-barrier.ts';
import { createPostgresStreamStore, type PostgresStreamStore } from './stream.ts';
import { assertSupportedPostgresVersion, createDb, type CreateDbOptions } from '../db.ts';
import { createPersistFactBatch } from '../fact-persistence.ts';
import type { ProbeRollupRuntimeState } from '../repositories/compaction/probe.ts';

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
    readonly publisherUnl: PostgresPublisherUnlStore;
    readonly negativeUnl: PostgresNegativeUnlStore;
    readonly amendments: PostgresAmendmentStore;
    readonly identity: PostgresIdentityStore;
    readonly ledgerBackfill: PostgresLedgerBackfillStore;
    readonly geo: PostgresGeoStore;
    readonly probe: PostgresProbeStore;
    readonly compaction: PostgresCompactionStore;
    readonly retention: PostgresRetentionStore;
    /**
     * Close the pool. The optional signal is the shared shutdown deadline: any late stream session-open
     * workflow is drained (so its row insert or compensating close lands first) before the pool ends,
     * and a straggler past the deadline is sealed out rather than left to race `pool.end()`. The
     * `pool.end()` await itself is bounded by the same deadline, so an unresponsive pool cannot overrun
     * the shutdown watchdog. A failure that lands after the deadline is observed, not left unhandled.
     */
    close(opts?: { readonly signal?: AbortSignal }): Promise<void>;
}

/** Construct an {@link ObserverStore} backed by a lazy Postgres connection pool for the given URL. */
export function createPostgresStore(connectionString: string, opts: CreatePostgresStoreOptions = {}): ObserverStore {
    const { db, close: closePool } = createDb(connectionString, opts);
    const now = opts.now ?? (() => new Date());
    const probeHotWindowMs = opts.probeHotWindowMs ?? DEFAULT_PROBE_HOT_WINDOW_MS;
    const confirmedPartitions = new Set<string>();
    const probeRollups: ProbeRollupRuntimeState = {
        dirtyHourVersions: new Map<number, number>(),
        lastAggregateUpperMs: null,
        lastCompleteDayUpperMs: null,
    };
    // One barrier shared by the stream store and this close: it counts in-flight session-open workflows
    // so the pool cannot end while one can still create a row or needs its compensating close.
    const sessionBarrier = new SessionOpenBarrier();

    return {
        // Force the lazy pool to open a connection so startup fails fast on an unreachable DB.
        async ping() {
            const result = await db.execute(sql`select current_setting('server_version_num') as server_version_num`);
            const [row] = result.rows as unknown as ReadonlyArray<{ readonly server_version_num?: unknown }>;
            assertSupportedPostgresVersion(row?.server_version_num);
        },
        persistFactBatch: createPersistFactBatch(db, {
            now,
            probeHotWindowMs,
            confirmedPartitions,
            dirtyProbeRollupHourVersions: probeRollups.dirtyHourVersions,
        }),
        crawl: createPostgresCrawlStore(db),
        streams: createPostgresStreamStore(db, { barrier: sessionBarrier, now }),
        publisherUnl: createPostgresPublisherUnlStore(db),
        negativeUnl: createPostgresNegativeUnlStore(db),
        amendments: createPostgresAmendmentStore(db),
        identity: createPostgresIdentityStore(db),
        ledgerBackfill: createPostgresLedgerBackfillStore(db),
        geo: createPostgresGeoStore(db),
        probe: createPostgresProbeStore(db),
        compaction: createPostgresCompactionStore(db, now, { confirmedPartitions, probeRollups }),
        retention: createPostgresRetentionStore(db),
        async close(closeOpts) {
            // Drain late session-open workflows (bounded by the shutdown deadline) before ending the pool.
            await sessionBarrier.drainAndSeal(closeOpts?.signal);
            // End the pool, but stop awaiting it at the shared deadline: an unresponsive pool.end() must
            // not overrun the watchdog. A late failure is observed rather than left unhandled.
            await closePoolWithinShutdown(closePool(), closeOpts?.signal);
        },
    };
}
