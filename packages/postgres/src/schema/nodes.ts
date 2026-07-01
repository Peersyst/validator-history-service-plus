import {
    pgTable,
    text,
    bigint,
    integer,
    doublePrecision,
    timestamp,
    primaryKey,
    index,
    uniqueIndex,
} from 'drizzle-orm/pg-core';
import { sql } from 'drizzle-orm';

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
        lat: doublePrecision('lat').notNull(),
        lon: doublePrecision('lon').notNull(),
        country: text('country'),
        countryCode: text('country_code'),
        region: text('region'),
        regionCode: text('region_code'),
    },
    (t) => [primaryKey({ columns: [t.nodePublicKey, t.changedAt] })],
);

// Changelog: one row only when a node's reported software version changes.
export const nodeVersion = pgTable(
    'node_version',
    {
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        changedAt: timestamp('changed_at', { withTimezone: true }).notNull(),
        version: text('version').notNull(),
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
    (t) => [primaryKey({ columns: [t.nodePublicKey, t.changedAt] })],
);

// One current coverage row per node (updated in place every crawl) plus a new row per prune event.
// `oldest_ledger`/`ledger_ranges` define the epoch. `newest_ledger`/`ledger_count`/`last_seen_at`
// are refreshed in place and carry the liveness signal. The partial unique index enforces one open
// row per node, the same one-open-row invariant `negative_unl` uses.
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
    ],
);

export const nodeProbe = pgTable(
    'node_probe',
    {
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        observedAt: timestamp('observed_at', { withTimezone: true }).notNull(),
        rttMs: integer('rtt_ms'),
        result: text('result').notNull(), // open set: 'success' | 'timeout' | ...
    },
    (t) => [
        primaryKey({ columns: [t.nodePublicKey, t.observedAt] }),
        index('node_probe_observed_brin').using('brin', t.observedAt),
    ],
);
