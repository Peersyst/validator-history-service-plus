import { nodePublicKeyToString, type NodePeerListingSnapshot } from '@vhs-plus/domain';
import { and, desc, eq, isNull, lt, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { nodePeerListing } from '../schema/index.ts';

// Row and operation types
//
type NodePeerListingRow = typeof nodePeerListing.$inferSelect;

// Write workflows and state transitions
//
/**
 * Apply successful direct-crawl adjacency snapshots. Only sources represented by a snapshot are
 * reconciled, so a fetch failure or an unseen source cannot close its current edges. The caller must
 * anchor every source and target identity first and keep this operation in the crawl transaction.
 * Crawl runs are scheduled serially with a non-decreasing clock. Existing history supplies a source
 * watermark as an extra stale-write guard; an initial empty snapshot intentionally writes no edge row.
 */
export async function applyNodePeerListingSnapshots(
    db: Db,
    snapshots: readonly NodePeerListingSnapshot[],
): Promise<void> {
    const ordered = [...snapshots].sort((a, b) => a.observedAt.getTime() - b.observedAt.getTime());
    for (const snapshot of ordered) {
        await applyNodePeerListingSnapshot(db, snapshot);
    }
}

// Private DB helpers
//
async function applyNodePeerListingSnapshot(db: Db, snapshot: NodePeerListingSnapshot): Promise<void> {
    const source = nodePublicKeyToString(snapshot.sourceNodePublicKey);
    const sourceWatermark = await loadSourceWatermark(db, source);
    if (sourceWatermark !== null && snapshot.observedAt.getTime() <= sourceWatermark.getTime()) {
        return;
    }
    const desired = new Set(
        snapshot.listedNodePublicKeys
            .map(nodePublicKeyToString)
            .filter((listedNodePublicKey) => listedNodePublicKey !== source),
    );
    const current = await db
        .select()
        .from(nodePeerListing)
        .where(and(eq(nodePeerListing.sourceNodePublicKey, source), isNull(nodePeerListing.supersededAt)))
        .for('update');
    const currentByTarget = new Map(current.map((row) => [row.listedNodePublicKey, row]));

    for (const row of current) {
        if (desired.has(row.listedNodePublicKey)) {
            await refreshCurrentEdge(db, row, snapshot.observedAt);
        } else {
            await closeCurrentEdge(db, row, snapshot.observedAt);
        }
    }

    for (const target of desired) {
        if (currentByTarget.has(target)) continue;
        const latest = await loadLatestEdge(db, source, target);
        if (latest !== null && !canOpenAfter(latest, snapshot.observedAt)) continue;
        await db
            .insert(nodePeerListing)
            .values({
                sourceNodePublicKey: source,
                listedNodePublicKey: target,
                epochStart: snapshot.observedAt,
                lastSeenAt: snapshot.observedAt,
            })
            .onConflictDoNothing();
    }
}

async function loadSourceWatermark(db: Db, source: string): Promise<Date | null> {
    const rows = await db
        .select({ lastSeenAt: nodePeerListing.lastSeenAt, supersededAt: nodePeerListing.supersededAt })
        .from(nodePeerListing)
        .where(eq(nodePeerListing.sourceNodePublicKey, source))
        .orderBy(
            desc(
                sql`greatest(${nodePeerListing.lastSeenAt}, coalesce(${nodePeerListing.supersededAt}, ${nodePeerListing.lastSeenAt}))`,
            ),
        )
        .limit(1);
    const latest = rows[0];
    if (latest === undefined) return null;
    if (latest.supersededAt === null || latest.lastSeenAt > latest.supersededAt) return latest.lastSeenAt;
    return latest.supersededAt;
}

async function refreshCurrentEdge(db: Db, row: NodePeerListingRow, observedAt: Date): Promise<void> {
    await db
        .update(nodePeerListing)
        .set({ lastSeenAt: sql`greatest(${nodePeerListing.lastSeenAt}, ${observedAt})` })
        .where(
            and(
                eq(nodePeerListing.sourceNodePublicKey, row.sourceNodePublicKey),
                eq(nodePeerListing.listedNodePublicKey, row.listedNodePublicKey),
                eq(nodePeerListing.epochStart, row.epochStart),
                isNull(nodePeerListing.supersededAt),
            ),
        );
}

async function closeCurrentEdge(db: Db, row: NodePeerListingRow, observedAt: Date): Promise<void> {
    await db
        .update(nodePeerListing)
        .set({ supersededAt: observedAt })
        .where(
            and(
                eq(nodePeerListing.sourceNodePublicKey, row.sourceNodePublicKey),
                eq(nodePeerListing.listedNodePublicKey, row.listedNodePublicKey),
                eq(nodePeerListing.epochStart, row.epochStart),
                isNull(nodePeerListing.supersededAt),
                // Equal timestamps do not establish that this absence happened after the last
                // presence. Keeping the edge is the monotonic, replay-safe choice.
                lt(nodePeerListing.lastSeenAt, observedAt),
            ),
        );
}

async function loadLatestEdge(db: Db, source: string, target: string): Promise<NodePeerListingRow | null> {
    const rows = await db
        .select()
        .from(nodePeerListing)
        .where(and(eq(nodePeerListing.sourceNodePublicKey, source), eq(nodePeerListing.listedNodePublicKey, target)))
        .orderBy(desc(nodePeerListing.epochStart))
        .limit(1);
    return rows[0] ?? null;
}

function canOpenAfter(latest: NodePeerListingRow, observedAt: Date): boolean {
    return latest.supersededAt !== null && observedAt.getTime() > latest.supersededAt.getTime();
}
