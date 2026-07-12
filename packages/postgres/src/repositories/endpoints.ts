import { decideNodeEndpointChange, nodePublicKeyToString, type NodePublicKey } from '@vhs-plus/domain';
import { and, eq, gte, inArray, lt, or, isNull, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { nodeEndpoint, nodeEndpointChange } from '../schema/index.ts';

// Row and operation types
//
export type NodeEndpointInsert = typeof nodeEndpoint.$inferInsert;
export type NodeEndpointChangeInsert = typeof nodeEndpointChange.$inferInsert;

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

/**
 * Expected failure when the same `(node_public_key, changed_at)` endpoint-change key already carries a
 * different move. Exact replay is idempotent, so this is only ever a genuine conflict: the crawl
 * transaction rolls back rather than silently choosing a last writer.
 */
export class NodeEndpointChangeConflictError extends Error {
    readonly _tag = 'NodeEndpointChangeConflict' as const;
    readonly nodePublicKey: string;
    readonly changedAt: Date;

    constructor(args: { readonly nodePublicKey: string; readonly changedAt: Date }) {
        super(`Conflicting node endpoint change for ${args.nodePublicKey} at ${args.changedAt.toISOString()}`);
        this.name = 'NodeEndpointChangeConflictError';
        this.nodePublicKey = args.nodePublicKey;
        this.changedAt = args.changedAt;
    }
}

// Write workflows and state transitions
//
/**
 * Apply direct-node endpoint sightings against their current rows. Existing current rows are locked with
 * SELECT FOR UPDATE so a concurrent crawl or geo stamp cannot interleave between the read and the write.
 * Same-node sightings fold in observation-time order (decideNodeEndpointChange), so a batch behaves like
 * the same sightings applied one crawl at a time. Initial discovery inserts only the current row; an
 * unchanged endpoint refreshes `last_seen` and writes no history; a changed IP or peer port appends one
 * `node_endpoint_change` row and updates the current row. A changed IP resets `last_geo_check_at` (so the
 * geo worker re-locates the new IP); a port-only change keeps it. Exact change replay is idempotent; a
 * different move at the same key raises {@link NodeEndpointChangeConflictError} and rolls the whole
 * transaction back. Identity is anchored by the caller. Empty batch returns early.
 */
export async function applyNodeEndpoints(db: Db, rows: readonly NodeEndpointInsert[]): Promise<void> {
    if (rows.length === 0) return;
    const ordered = [...rows].sort((a, b) => a.lastSeen.getTime() - b.lastSeen.getTime());
    const keys = [...new Set(ordered.map((row) => row.nodePublicKey))];
    const currentRows = await db
        .select()
        .from(nodeEndpoint)
        .where(inArray(nodeEndpoint.nodePublicKey, keys))
        .for('update');
    const foldByKey = new Map<string, EndpointFoldState>(
        currentRows.map((row) => [
            row.nodePublicKey,
            { ip: row.ip, port: row.port, lastSeen: row.lastSeen, lastGeoCheckAt: row.lastGeoCheckAt },
        ]),
    );

    // Change rows are keyed by (node, changed_at). Exact same-key replay is idempotent, while different
    // values at the same natural key are a conflict and must roll the transaction back.
    const changeRows = new Map<string, NodeEndpointChangeInsert>();
    for (const row of ordered) {
        const current = foldByKey.get(row.nodePublicKey);
        const decision = decideNodeEndpointChange(
            current === undefined ? undefined : { ip: current.ip, peerPort: current.port },
            { nodePublicKey: row.nodePublicKey as NodePublicKey, observedAt: row.lastSeen, ip: row.ip, peerPort: row.port },
        );
        switch (decision.kind) {
            case 'initial':
                foldByKey.set(row.nodePublicKey, {
                    ip: row.ip,
                    port: row.port,
                    lastSeen: row.lastSeen,
                    lastGeoCheckAt: null,
                });
                break;
            case 'refresh':
                // Only advance last_seen; keep ip/port and the geo-check stamp.
                foldByKey.set(row.nodePublicKey, { ...current!, lastSeen: laterOf(current!.lastSeen, row.lastSeen) });
                break;
            case 'changed': {
                const ipMoved = decision.previousIp !== row.ip;
                const changeRow: NodeEndpointChangeInsert = {
                    nodePublicKey: row.nodePublicKey,
                    changedAt: row.lastSeen,
                    previousIp: decision.previousIp,
                    previousPeerPort: decision.previousPeerPort,
                    newIp: row.ip,
                    newPeerPort: row.port,
                };
                const key = changeKey(row.nodePublicKey, row.lastSeen);
                const pending = changeRows.get(key);
                if (pending !== undefined && !sameEndpointChange(pending, changeRow)) {
                    throw new NodeEndpointChangeConflictError({
                        nodePublicKey: row.nodePublicKey,
                        changedAt: row.lastSeen,
                    });
                }
                changeRows.set(key, changeRow);
                foldByKey.set(row.nodePublicKey, {
                    ip: row.ip,
                    port: row.port,
                    lastSeen: laterOf(current!.lastSeen, row.lastSeen),
                    // A changed IP resets the geo check; a port-only move keeps the existing stamp.
                    lastGeoCheckAt: ipMoved ? null : current!.lastGeoCheckAt,
                });
                break;
            }
        }
    }

    await appendNodeEndpointChanges(db, [...changeRows.values()]);

    const finalRows: NodeEndpointInsert[] = [...foldByKey.entries()].map(([key, state]) => ({
        nodePublicKey: key,
        ip: state.ip,
        port: state.port,
        lastSeen: state.lastSeen,
        lastGeoCheckAt: state.lastGeoCheckAt,
    }));
    await db
        .insert(nodeEndpoint)
        .values(finalRows)
        .onConflictDoUpdate({
            target: nodeEndpoint.nodePublicKey,
            set: {
                ip: sql`excluded.ip`,
                port: sql`excluded.port`,
                lastSeen: sql`excluded.last_seen`,
                lastGeoCheckAt: sql`excluded.last_geo_check_at`,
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
 * recency clause stops a node that vanished from the network from consuming a rate-limited GeoIP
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

// Private DB helpers
//
/**
 * Append accepted endpoint-change rows. Insert first, verify on conflict: identical replay of the same
 * `(node, changed_at)` move is idempotent, but a different move at that key is a real conflict that must
 * roll the whole endpoint update back rather than swallow the divergence.
 */
async function appendNodeEndpointChanges(db: Db, rows: readonly NodeEndpointChangeInsert[]): Promise<void> {
    if (rows.length === 0) return;
    const inserted = await db
        .insert(nodeEndpointChange)
        .values([...rows])
        .onConflictDoNothing()
        .returning({ nodePublicKey: nodeEndpointChange.nodePublicKey, changedAt: nodeEndpointChange.changedAt });
    const insertedKeys = new Set(inserted.map((row) => changeKey(row.nodePublicKey, row.changedAt)));
    for (const row of rows) {
        if (!insertedKeys.has(changeKey(row.nodePublicKey, row.changedAt))) {
            await assertNodeEndpointChangeReplayOrConflict(db, row);
        }
    }
}

async function assertNodeEndpointChangeReplayOrConflict(db: Db, row: NodeEndpointChangeInsert): Promise<void> {
    const existing = await db
        .select({
            previousIp: nodeEndpointChange.previousIp,
            previousPeerPort: nodeEndpointChange.previousPeerPort,
            newIp: nodeEndpointChange.newIp,
            newPeerPort: nodeEndpointChange.newPeerPort,
        })
        .from(nodeEndpointChange)
        .where(and(eq(nodeEndpointChange.nodePublicKey, row.nodePublicKey), eq(nodeEndpointChange.changedAt, row.changedAt)))
        .limit(1);
    const current = existing[0];
    if (
        current !== undefined &&
        current.previousIp === row.previousIp &&
        current.previousPeerPort === row.previousPeerPort &&
        current.newIp === row.newIp &&
        current.newPeerPort === row.newPeerPort
    ) {
        return;
    }
    throw new NodeEndpointChangeConflictError({ nodePublicKey: row.nodePublicKey, changedAt: row.changedAt });
}

// Private row builders and merge rules
//
/** The in-memory current endpoint state folded across one batch of same-node sightings. */
interface EndpointFoldState {
    readonly ip: string;
    readonly port: number;
    readonly lastSeen: Date;
    readonly lastGeoCheckAt: Date | null;
}

function changeKey(nodePublicKey: string, changedAt: Date): string {
    return `${nodePublicKey}|${changedAt.getTime()}`;
}

function sameEndpointChange(left: NodeEndpointChangeInsert, right: NodeEndpointChangeInsert): boolean {
    return (
        left.previousIp === right.previousIp &&
        left.previousPeerPort === right.previousPeerPort &&
        left.newIp === right.newIp &&
        left.newPeerPort === right.newPeerPort
    );
}

function laterOf(a: Date, b: Date): Date {
    return a.getTime() >= b.getTime() ? a : b;
}
