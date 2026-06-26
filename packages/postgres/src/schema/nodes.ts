import { pgTable, text, bigint, integer, doublePrecision, timestamp, primaryKey, index } from 'drizzle-orm/pg-core';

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

// /crawl can omit metrics, so these sample columns stay nullable.
export const nodeStatus = pgTable(
    'node_status',
    {
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        observedAt: timestamp('observed_at', { withTimezone: true }).notNull(),
        serverState: text('server_state'),
        version: text('version'),
        ioLatencyMs: integer('io_latency_ms'),
        loadFactorServer: doublePrecision('load_factor_server'),
        uptimeS: bigint('uptime_s', { mode: 'number' }),
        oldestLedger: bigint('oldest_ledger', { mode: 'number' }),
        newestLedger: bigint('newest_ledger', { mode: 'number' }),
        ledgerRanges: integer('ledger_ranges'),
        ledgerCount: bigint('ledger_count', { mode: 'number' }),
        inboundCount: integer('inbound_count'),
        outboundCount: integer('outbound_count'),
    },
    (t) => [
        primaryKey({ columns: [t.nodePublicKey, t.observedAt] }),
        index('node_status_observed_brin').using('brin', t.observedAt),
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
