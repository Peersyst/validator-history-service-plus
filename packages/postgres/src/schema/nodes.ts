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

const maxSafeIntegerSql = sql.raw(String(Number.MAX_SAFE_INTEGER));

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
// provenance is direct, so a stale lister can never write a false downgrade (see DOCS 5.1 and 6.5).
// The default backfills historical rows (which predate the distinction) as direct.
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

// One current coverage row per node (updated in place every crawl) plus a new row per prune event.
// `oldest_ledger`/`ledger_ranges` define the epoch. `newest_ledger`/`ledger_count`/`last_seen_at`
// are refreshed in place and carry the liveness signal. The partial unique index enforces one open
// row per node, the same one-open-row rule `negative_unl` uses.
export const nodeCoverage = pgTable(
    'node_coverage',
    {
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        epochStart: timestamp('epoch_start', { withTimezone: true }).notNull(),
        oldestLedger: bigint('oldest_ledger', { mode: 'number' }),
        ledgerRanges: integer('ledger_ranges'),
        newestLedger: bigint('newest_ledger', { mode: 'number' }),
        ledgerCount: bigint('ledger_count', { mode: 'number' }),
        lastSeenAt: timestamp('last_seen_at', { withTimezone: true }).notNull(),
        supersededAt: timestamp('superseded_at', { withTimezone: true }), // null = current row
    },
    (t) => [
        primaryKey({ columns: [t.nodePublicKey, t.epochStart] }),
        uniqueIndex('node_coverage_one_current')
            .on(t.nodePublicKey)
            .where(sql`${t.supersededAt} is null`),
        // Retention prunes closed epochs by superseded_at across every node. Epoch rows are written in
        // chronological order, so a compact BRIN supports the range cutoff without duplicating the table.
        index('node_coverage_superseded_brin').using('brin', t.supersededAt),
        // A row is only ever superseded by a later observation, so a supersede that predates its own
        // epoch fails loudly here, the same interval backstop `node_connection_session` uses.
        check('node_coverage_superseded_order', sql`${t.supersededAt} is null or ${t.supersededAt} >= ${t.epochStart}`),
        // The epoch span is set as a unit: `decideNodeCoverage` only writes `oldest_ledger` and
        // `ledger_ranges` together (both from a direct, complete reading) or leaves both null until
        // one arrives, so one-set-one-null is an impossible span. `newest_ledger`/`ledger_count` are
        // deliberately left out: they are liveness carried straight from the observation with
        // independent nullability, so a node reporting one without the other is a legitimate shape.
        check('node_coverage_span_shape', sql`(${t.oldestLedger} is null) = (${t.ledgerRanges} is null)`),
        check(
            'node_coverage_oldest_ledger_safe_positive',
            sql`${t.oldestLedger} is null or (${t.oldestLedger} > 0 and ${t.oldestLedger} <= ${maxSafeIntegerSql})`,
        ),
        check(
            'node_coverage_newest_ledger_safe_positive',
            sql`${t.newestLedger} is null or (${t.newestLedger} > 0 and ${t.newestLedger} <= ${maxSafeIntegerSql})`,
        ),
    ],
);

// Observer-relative adjacency history from successful direct `/crawl` responses. Each source -> listed
// identity pair has at most one open interval. An empty successful snapshot closes every currently open
// edge for that source; an unseen or failed source produces no snapshot and therefore changes nothing.
export const nodePeerListing = pgTable(
    'node_peer_listing',
    {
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
        primaryKey({ columns: [t.sourceNodePublicKey, t.listedNodePublicKey, t.epochStart] }),
        uniqueIndex('node_peer_listing_one_current')
            .on(t.sourceNodePublicKey, t.listedNodePublicKey)
            .where(sql`${t.supersededAt} is null`),
        index('node_peer_listing_current_listed')
            .on(t.listedNodePublicKey, t.sourceNodePublicKey)
            .where(sql`${t.supersededAt} is null`),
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
// 'superseded'. The raw WebSocket close code stays a nullable diagnostic.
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
        closeReason: text('close_reason'),
        closeCode: integer('close_code'),
    },
    (t) => [
        index('node_connection_session_opened_brin').using('brin', t.openedAt),
        index('node_connection_session_closed').on(t.closedAt),
        uniqueIndex('node_connection_session_one_open')
            .on(t.nodePublicKey)
            .where(sql`${t.closedAt} is null`),
        check('node_connection_session_interval_order', sql`${t.closedAt} is null or ${t.closedAt} >= ${t.openedAt}`),
        check(
            'node_connection_session_close_lifecycle',
            sql`(${t.closedAt} is null and ${t.closeReason} is null and ${t.closeCode} is null) or (${t.closedAt} is not null and ${t.closeReason} is not null)`,
        ),
        check(
            'node_connection_session_close_reason_check',
            sql`${t.closeReason} is null or ${t.closeReason} in ('close', 'error', 'observer_shutdown', 'observer_restart', 'superseded')`,
        ),
    ],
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
        result: text('result').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.nodePublicKey, t.observedAt] }),
        index('node_probe_observed_brin').using('brin', t.observedAt),
        check(
            'node_probe_result_check',
            sql`${t.result} in ('success', 'timeout', 'connect_failed', 'handshake_failed', 'identity_mismatch')`,
        ),
        check(
            'node_probe_outcome_shape',
            sql`(${t.result} = 'success' and ${t.rttMs} is not null and ${t.rttMs} >= 0) or (${t.result} <> 'success' and ${t.rttMs} is null)`,
        ),
    ],
);
