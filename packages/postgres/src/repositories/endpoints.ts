import { nodePublicKeyToString, type NodePublicKey } from '@vhs-plus/domain';
import { and, eq, gte, lt, or, isNull, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { nodeEndpoint } from '../schema/index.ts';

// Row and operation types
//
export type NodeEndpointInsert = typeof nodeEndpoint.$inferInsert;

/** A direct crawl endpoint accepted by persistence. Structural, using the domain key, not an xrpl import. */
export interface DirectCrawlEndpoint {
    readonly nodePublicKey: NodePublicKey;
    readonly ip: string;
    readonly peerPort: number;
}

/** One probe target: a direct, recently-seen node endpoint to dial. */
export interface ProbeTarget {
    readonly nodePublicKey: NodePublicKey;
    readonly ip: string;
    readonly port: number;
}

/** One geo target: a direct, recently-seen node whose location may be stale. */
export interface GeoTarget {
    readonly nodePublicKey: NodePublicKey;
    readonly ip: string;
}

// Primitive writes
//
/**
 * Upsert direct-node endpoints (ip/port/last_seen). On conflict the crawl path owns only those three
 * columns; it never touches the geo worker's `last_geo_check_at`, EXCEPT that a changed IP resets it to
 * null so the geo worker re-locates the new IP on its next tick (making the staleness gate effectively
 * per (node, current ip)). Same IP preserves `last_geo_check_at` untouched. Empty batch returns early.
 * Identity is anchored by the caller (the crawl transaction inserts node rows before this).
 */
export async function upsertNodeEndpoints(db: Db, rows: readonly NodeEndpointInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db
        .insert(nodeEndpoint)
        .values([...rows])
        .onConflictDoUpdate({
            target: nodeEndpoint.nodePublicKey,
            set: {
                ip: sql`excluded.ip`,
                port: sql`excluded.port`,
                lastSeen: sql`excluded.last_seen`,
                // The pre-update stored ip vs the proposed ip: reset the geo check only when it moved.
                lastGeoCheckAt: sql`case when ${nodeEndpoint.ip} is distinct from excluded.ip then null else ${nodeEndpoint.lastGeoCheckAt} end`,
            },
        });
}

/** Stamp a geo check regardless of whether geo changed, so a no-change reading still backs off for the window. */
export async function markGeoChecked(
    db: Db,
    args: { readonly nodePublicKey: NodePublicKey; readonly checkedAt: Date },
): Promise<void> {
    await db
        .update(nodeEndpoint)
        .set({ lastGeoCheckAt: args.checkedAt })
        .where(eq(nodeEndpoint.nodePublicKey, nodePublicKeyToString(args.nodePublicKey)));
}

// Public reads
//
/** Direct, recently-seen nodes to probe. `recencyCutoff = now - recencyMs`. */
export async function loadProbeTargets(
    db: Db,
    args: { readonly recencyCutoff: Date },
): Promise<readonly ProbeTarget[]> {
    const rows = await db
        .select({ nodePublicKey: nodeEndpoint.nodePublicKey, ip: nodeEndpoint.ip, port: nodeEndpoint.port })
        .from(nodeEndpoint)
        .where(gte(nodeEndpoint.lastSeen, args.recencyCutoff));
    return rows.map((r) => ({ nodePublicKey: r.nodePublicKey as NodePublicKey, ip: r.ip, port: r.port }));
}

/**
 * Nodes to geolocate: never checked or checked before `stalenessCutoff`, AND still recently seen. The
 * recency clause stops a node that vanished from the network from consuming a rate-limited GeoLite2
 * lookup every stalenessDays forever (node_endpoint is current-only and never pruned).
 */
export async function loadGeoTargets(
    db: Db,
    args: { readonly stalenessCutoff: Date; readonly recencyCutoff: Date },
): Promise<readonly GeoTarget[]> {
    const rows = await db
        .select({ nodePublicKey: nodeEndpoint.nodePublicKey, ip: nodeEndpoint.ip })
        .from(nodeEndpoint)
        .where(
            and(
                or(isNull(nodeEndpoint.lastGeoCheckAt), lt(nodeEndpoint.lastGeoCheckAt, args.stalenessCutoff)),
                gte(nodeEndpoint.lastSeen, args.recencyCutoff),
            ),
        );
    return rows.map((r) => ({ nodePublicKey: r.nodePublicKey as NodePublicKey, ip: r.ip }));
}
