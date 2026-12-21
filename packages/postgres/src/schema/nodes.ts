import {
    pgTable,
    text,
    boolean,
    bigint,
    bigserial,
    integer,
    doublePrecision,
    timestamp,
    primaryKey,
    index,
    uniqueIndex,
    check,
    pgView,
} from 'drizzle-orm/pg-core';
import { isNull, sql } from 'drizzle-orm';
import type { NodeConnectionCloseReason, ProbeResult } from '@vhs-plus/domain';

const maxSafeIntegerSql = sql.raw(String(Number.MAX_SAFE_INTEGER));
const maxXrplNetworkIdSql = sql.raw('4294967295');

// Schema-local exhaustive mappings pin the persisted vocabulary to the domain unions. A new close
// reason or probe result must be added to the domain type AND to the coverage object below, or this
// file stops compiling. The Drizzle column type and the generated CHECK list are both derived from the
// same mapping, so the persisted column and the constraint can never drift apart. This mirrors the
// crawl-run pattern in schema/ops.ts. The literal values are unchanged, so no migration is required.
const nodeConnectionCloseReasonCoverage = {
    close: true,
    error: true,
    observer_shutdown: true,
    observer_restart: true,
    superseded: true,
    stale: true,
    network_mismatch: true,
} as const satisfies Record<NodeConnectionCloseReason, true>;
const nodeConnectionCloseReasons = Object.keys(nodeConnectionCloseReasonCoverage) as [
    NodeConnectionCloseReason,
    ...NodeConnectionCloseReason[],
];
const nodeConnectionCloseReasonSqlList = sql.raw(nodeConnectionCloseReasons.map((reason) => `'${reason}'`).join(', '));

const probeResultCoverage = {
    success: true,
    timeout: true,
    connect_failed: true,
    handshake_failed: true,
    identity_mismatch: true,
} as const satisfies Record<ProbeResult, true>;
export const probeResults = Object.keys(probeResultCoverage) as [ProbeResult, ...ProbeResult[]];
const probeResultSqlList = sql.raw(probeResults.map((result) => `'${result}'`).join(', '));

// Each probe result maps 1:1 to its rollup count column. Exhaustive over ProbeResult so a new result
// cannot be stored in raw node_probe rows yet silently omitted from the
// durable rollups: probe-rollups.ts derives the rollup classification from this map. The keys drive the
// order the rollup SQL emits, and it matches `probeResults` above.
export const probeResultRollupColumnByResult = {
    success: 'success_count',
    timeout: 'timeout_count',
    connect_failed: 'connect_failed_count',
    handshake_failed: 'handshake_failed_count',
    identity_mismatch: 'identity_mismatch_count',
} as const satisfies Record<ProbeResult, string>;

export const node = pgTable('node', {
    publicKey: text('public_key').primaryKey(),
    firstSeen: timestamp('first_seen', { withTimezone: true }).notNull(),
});

export const nodeGeo = pgTable(
    'node_geo',
    {
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        changedAt: timestamp('changed_at', { withTimezone: true }).notNull(),
        // The crawled IP this reading was resolved from: connection context, never identity. A new row
        // is appended when the IP changes even if the resolved location is identical (see decideNodeGeoChange).
        ip: text('ip').notNull(),
        lat: doublePrecision('lat').notNull(),
        lon: doublePrecision('lon').notNull(),
        country: text('country'),
        countryCode: text('country_code'),
        region: text('region'),
        regionCode: text('region_code'),
    },
    (t) => [primaryKey({ columns: [t.nodePublicKey, t.changedAt] })],
);

// Changelog: one row only when a node's reported software version changes. `direct` records
// provenance: true when the value came from the node's own `/crawl` fetch, false when it came
// second-hand from a peer listing. A listed observation must never overwrite a value whose current
// provenance is direct, so a stale lister can never write a false downgrade.
export const nodeVersion = pgTable(
    'node_version',
    {
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        changedAt: timestamp('changed_at', { withTimezone: true }).notNull(),
        version: text('version').notNull(),
        direct: boolean('direct').notNull().default(true),
    },
    (t) => [primaryKey({ columns: [t.nodePublicKey, t.changedAt] })],
);

// Changelog: one row only when server_state changes. Listed-only observations have version, not state.
export const nodeState = pgTable(
    'node_state',
    {
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        changedAt: timestamp('changed_at', { withTimezone: true }).notNull(),
        serverState: text('server_state').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.nodePublicKey, t.changedAt] }),
        // Retention prunes by changed_at across every node, so the PK's node-first order cannot support it.
        index('node_state_changed_brin').using('brin', t.changedAt),
    ],
);

// One current coverage row per node, keyed by node_public_key. This is current state, not history:
// only a direct observation with fully parsed coverage (decideNodeCoverage) inserts or updates it, so
// every column is a first-hand reading and all four span columns are always present together. A prune
// (a direct ledger-count decrease) appends a `node_prune_event` instead of superseding this row.
export const nodeCoverage = pgTable(
    'node_coverage',
    {
        nodePublicKey: text('node_public_key')
            .primaryKey()
            .references(() => node.publicKey),
        oldestLedger: bigint('oldest_ledger', { mode: 'number' }).notNull(),
        ledgerRanges: integer('ledger_ranges').notNull(),
        newestLedger: bigint('newest_ledger', { mode: 'number' }).notNull(),
        ledgerCount: bigint('ledger_count', { mode: 'number' }).notNull(),
        lastObservedAt: timestamp('last_observed_at', { withTimezone: true }).notNull(),
    },
    (t) => [
        check(
            'node_coverage_oldest_ledger_safe_positive',
            sql`${t.oldestLedger} > 0 and ${t.oldestLedger} <= ${maxSafeIntegerSql}`,
        ),
        check(
            'node_coverage_newest_ledger_safe_positive',
            sql`${t.newestLedger} > 0 and ${t.newestLedger} <= ${maxSafeIntegerSql}`,
        ),
    ],
);

// Forever history: one row per direct ledger-count decrease (a prune), keyed by (node, observed_at) so
// replaying the same crawl stays idempotent. `new_ledger_count < previous_ledger_count` is the defining
// invariant. `oldest_ledger` is the newly reported oldest and is non-null because a prune decision only
// ever comes from parsed direct coverage. This rare history is kept forever, never routed through
// generic retention.
export const nodePruneEvent = pgTable(
    'node_prune_event',
    {
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        observedAt: timestamp('observed_at', { withTimezone: true }).notNull(),
        previousLedgerCount: bigint('previous_ledger_count', { mode: 'number' }).notNull(),
        newLedgerCount: bigint('new_ledger_count', { mode: 'number' }).notNull(),
        oldestLedger: bigint('oldest_ledger', { mode: 'number' }).notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.nodePublicKey, t.observedAt] }),
        check('node_prune_event_count_decrease', sql`${t.newLedgerCount} < ${t.previousLedgerCount}`),
        check(
            'node_prune_event_counts_safe_nonneg',
            sql`${t.previousLedgerCount} >= 0 and ${t.previousLedgerCount} <= ${maxSafeIntegerSql} and ${t.newLedgerCount} >= 0 and ${t.newLedgerCount} <= ${maxSafeIntegerSql}`,
        ),
        check(
            'node_prune_event_oldest_ledger_safe_positive',
            sql`${t.oldestLedger} > 0 and ${t.oldestLedger} <= ${maxSafeIntegerSql}`,
        ),
    ],
);

// Observer-relative adjacency history from successful direct `/crawl` responses. Each source -> listed
// identity pair has at most one open interval. An empty successful snapshot closes every currently open
// edge for that source. An unseen or failed source produces no snapshot and therefore changes nothing.
export const nodePeerListing = pgTable(
    'node_peer_listing',
    {
        id: bigserial('id', { mode: 'number' }).primaryKey(),
        sourceNodePublicKey: text('source_node_public_key')
            .notNull()
            .references(() => node.publicKey),
        listedNodePublicKey: text('listed_node_public_key')
            .notNull()
            .references(() => node.publicKey),
        epochStart: timestamp('epoch_start', { withTimezone: true }).notNull(),
        lastSeenAt: timestamp('last_seen_at', { withTimezone: true }).notNull(),
        supersededAt: timestamp('superseded_at', { withTimezone: true }),
    },
    (t) => [
        // Two ML-DSA node keys exceed PostgreSQL's btree tuple limit. The full identities remain
        // stored and joined as text; SHA-256 only bounds the listed-key part of the unique indexes.
        uniqueIndex('node_peer_listing_epoch').on(
            t.sourceNodePublicKey,
            sql`sha256(${t.listedNodePublicKey}::bytea)`,
            t.epochStart,
        ),
        uniqueIndex('node_peer_listing_one_current')
            .on(t.sourceNodePublicKey, sql`sha256(${t.listedNodePublicKey}::bytea)`)
            .where(isNull(t.supersededAt)),
        index('node_peer_listing_current_listed').on(t.listedNodePublicKey).where(isNull(t.supersededAt)),
        index('node_peer_listing_source_watermark').on(
            t.sourceNodePublicKey,
            sql`greatest(${t.lastSeenAt}, coalesce(${t.supersededAt}, ${t.lastSeenAt}))`,
        ),
        index('node_peer_listing_superseded').on(t.supersededAt),
        check('node_peer_listing_distinct_nodes', sql`${t.sourceNodePublicKey} <> ${t.listedNodePublicKey}`),
        check('node_peer_listing_seen_order', sql`${t.lastSeenAt} >= ${t.epochStart}`),
        check(
            'node_peer_listing_superseded_order',
            sql`${t.supersededAt} is null or ${t.supersededAt} >= ${t.lastSeenAt}`,
        ),
    ],
);

/** Current observer-relative topology, derived from open listing intervals rather than cached separately. */
export const nodePeerListingCurrent = pgView('node_peer_listing_current').as((qb) =>
    qb
        .select({
            sourceNodePublicKey: nodePeerListing.sourceNodePublicKey,
            listedNodePublicKey: nodePeerListing.listedNodePublicKey,
            epochStart: nodePeerListing.epochStart,
            lastSeenAt: nodePeerListing.lastSeenAt,
        })
        .from(nodePeerListing)
        .where(isNull(nodePeerListing.supersededAt)),
);

// One interval row per usable WebSocket connection to a node. The open-session rule is keyed
// by canonical node public key. `endpoint_url` is connection context only, never identity. Open
// rows have `closed_at`, `close_reason`, and `close_code` all null. Closed rows always carry a
// reason from the fixed vocabulary: 'close', 'error', 'observer_shutdown', 'observer_restart',
// 'superseded', 'stale', 'network_mismatch'. The raw WebSocket close code stays a nullable diagnostic.
export const nodeConnectionSession = pgTable(
    'node_connection_session',
    {
        sessionId: bigserial('session_id', { mode: 'number' }).primaryKey(),
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        endpointUrl: text('endpoint_url').notNull(),
        openedAt: timestamp('opened_at', { withTimezone: true }).notNull(),
        closedAt: timestamp('closed_at', { withTimezone: true }),
        closeReason: text('close_reason', { enum: nodeConnectionCloseReasons }),
        closeCode: integer('close_code'),
    },
    (t) => [
        index('node_connection_session_opened_brin').using('brin', t.openedAt),
        index('node_connection_session_closed').on(t.closedAt),
        uniqueIndex('node_connection_session_one_open').on(t.nodePublicKey).where(isNull(t.closedAt)),
        check('node_connection_session_interval_order', sql`${t.closedAt} is null or ${t.closedAt} >= ${t.openedAt}`),
        check(
            'node_connection_session_close_lifecycle',
            sql`(${t.closedAt} is null and ${t.closeReason} is null and ${t.closeCode} is null) or (${t.closedAt} is not null and ${t.closeReason} is not null)`,
        ),
        check(
            'node_connection_session_close_reason_check',
            sql`${t.closeReason} is null or ${t.closeReason} in (${nodeConnectionCloseReasonSqlList})`,
        ),
    ],
);

// Bounded observer-relative episodes for stream endpoints that report another XRPL network. Each
// retry observation extends the latest episode while it remains inside `recent_until`; a later
// observation starts another row. The status view derives recent/stale from the DB clock and never
// claims the remote endpoint was globally repaired.
export const streamNetworkMismatch = pgTable(
    'stream_network_mismatch',
    {
        id: bigserial('id', { mode: 'number' }).primaryKey(),
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        endpointUrl: text('endpoint_url').notNull(),
        expectedNetworkId: bigint('expected_network_id', { mode: 'number' }).notNull(),
        actualNetworkId: bigint('actual_network_id', { mode: 'number' }).notNull(),
        firstObservedAt: timestamp('first_observed_at', { withTimezone: true }).notNull(),
        lastObservedAt: timestamp('last_observed_at', { withTimezone: true }).notNull(),
        recentUntil: timestamp('recent_until', { withTimezone: true }).notNull(),
    },
    (t) => [
        uniqueIndex('stream_network_mismatch_episode_identity').on(
            t.nodePublicKey,
            t.endpointUrl,
            t.expectedNetworkId,
            t.actualNetworkId,
            t.firstObservedAt,
        ),
        index('stream_network_mismatch_identity_latest').on(
            t.nodePublicKey,
            t.endpointUrl,
            t.expectedNetworkId,
            t.actualNetworkId,
            t.lastObservedAt,
        ),
        index('stream_network_mismatch_recent_until_brin').using('brin', t.recentUntil),
        check(
            'stream_network_mismatch_network_ids_safe_nonneg',
            sql`${t.expectedNetworkId} >= 0 and ${t.expectedNetworkId} <= ${maxXrplNetworkIdSql} and ${t.actualNetworkId} >= 0 and ${t.actualNetworkId} <= ${maxXrplNetworkIdSql}`,
        ),
        check('stream_network_mismatch_different_networks', sql`${t.expectedNetworkId} <> ${t.actualNetworkId}`),
        check(
            'stream_network_mismatch_observation_order',
            sql`${t.firstObservedAt} <= ${t.lastObservedAt} and ${t.lastObservedAt} <= ${t.recentUntil}`,
        ),
    ],
);

export const streamNetworkMismatchStatus = pgView('stream_network_mismatch_status').as((qb) =>
    qb
        .select({
            id: streamNetworkMismatch.id,
            nodePublicKey: streamNetworkMismatch.nodePublicKey,
            endpointUrl: streamNetworkMismatch.endpointUrl,
            expectedNetworkId: streamNetworkMismatch.expectedNetworkId,
            actualNetworkId: streamNetworkMismatch.actualNetworkId,
            firstObservedAt: streamNetworkMismatch.firstObservedAt,
            lastObservedAt: streamNetworkMismatch.lastObservedAt,
            recentUntil: streamNetworkMismatch.recentUntil,
            status: sql<
                'recent' | 'stale'
            >`case when ${streamNetworkMismatch.recentUntil} >= now() then 'recent' else 'stale' end`.as('status'),
        })
        .from(streamNetworkMismatch),
);

// One observer-relative probe (observer -> node RTT) per row. Same pattern as `validation`:
// `0000_init.sql` declares this table `PARTITION BY RANGE ("observed_at")` by hand (drizzle-kit cannot
// express PARTITION BY), and the TS schema stays the logical unpartitioned shape. Hourly range
// partitions are created lazily by the persistence layer (recordNodeProbes -> ensure partitions).
// `rtt_ms` is non-null only for result='success'.
export const nodeProbe = pgTable(
    'node_probe',
    {
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        observedAt: timestamp('observed_at', { withTimezone: true }).notNull(),
        rttMs: integer('rtt_ms'),
        result: text('result', { enum: probeResults }).notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.nodePublicKey, t.observedAt] }),
        index('node_probe_observed_brin').using('brin', t.observedAt),
        check('node_probe_result_check', sql`${t.result} in (${probeResultSqlList})`),
        check(
            'node_probe_outcome_shape',
            sql`(${t.result} = 'success' and ${t.rttMs} is not null and ${t.rttMs} >= 0) or (${t.result} <> 'success' and ${t.rttMs} is null)`,
        ),
    ],
);
