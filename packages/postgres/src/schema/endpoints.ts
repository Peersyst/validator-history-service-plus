import { sql } from 'drizzle-orm';
import { pgTable, text, integer, timestamp, check, primaryKey } from 'drizzle-orm/pg-core';
import { node } from './nodes.ts';

// One current endpoint row per node, existing ONLY for direct nodes (nodes the observer reached
// first-hand at a public IP via /crawl). Listed second-hand peers are never stored: not-direct means
// the observer could not contact it. `ip`/`peer_port` and `last_seen` are connection context owned by
// the crawl path. `last_geo_check_at` is owned by the geo worker. The two writers must never clobber each
// other's columns: the crawl upsert sets ip/peer_port/last_seen (and resets last_geo_check_at only on an
// IP change), the geo worker stamps last_geo_check_at only when the current IP still matches its lookup
// target, atomically with any geo changelog write. `peer_port` is the peer port that answered /crawl
// (2459 or 51235), never a stream WebSocket port. Current-only and never pruned.
export const nodeEndpoint = pgTable(
    'node_endpoint',
    {
        nodePublicKey: text('node_public_key')
            .primaryKey()
            .references(() => node.publicKey),
        ip: text('ip').notNull(),
        peerPort: integer('peer_port').notNull(),
        lastSeen: timestamp('last_seen', { withTimezone: true }).notNull(),
        lastGeoCheckAt: timestamp('last_geo_check_at', { withTimezone: true }), // null = never geolocated
    },
    (t) => [check('node_endpoint_peer_port_range', sql`${t.peerPort} between 1 and 65535`)],
);
// Forever history: one row per real direct endpoint move (a changed IP or peer port), keyed by
// (node, changed_at) so replaying the same crawl stays idempotent. Initial discovery and unchanged
// refreshes append nothing (decideNodeEndpointChange). The previous and new endpoint must differ, and
// both peer ports stay in the network range. Kept forever, never routed through generic retention.
export const nodeEndpointChange = pgTable(
    'node_endpoint_change',
    {
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        changedAt: timestamp('changed_at', { withTimezone: true }).notNull(),
        previousIp: text('previous_ip').notNull(),
        previousPeerPort: integer('previous_peer_port').notNull(),
        newIp: text('new_ip').notNull(),
        newPeerPort: integer('new_peer_port').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.nodePublicKey, t.changedAt] }),
        check('node_endpoint_change_previous_port_range', sql`${t.previousPeerPort} between 1 and 65535`),
        check('node_endpoint_change_new_port_range', sql`${t.newPeerPort} between 1 and 65535`),
        // A change row exists only for a real move, so the previous and new endpoint must differ.
        check(
            'node_endpoint_change_actual_change',
            sql`${t.previousIp} is distinct from ${t.newIp} or ${t.previousPeerPort} is distinct from ${t.newPeerPort}`,
        ),
    ],
);
