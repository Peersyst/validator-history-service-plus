import { nodePublicKeyToString, type NodePeerListingSnapshot } from '@vhs-plus/domain';
import { and, desc, inArray, isNull, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { nodePeerListing } from '../schema/index.ts';

// Row and operation types
//
type NodePeerListingRow = Omit<typeof nodePeerListing.$inferSelect, 'id'>;
type NodePeerListingInsert = typeof nodePeerListing.$inferInsert;

interface PreparedSnapshot {
    readonly source: string;
    readonly desiredTargets: ReadonlySet<string>;
    readonly observedAt: Date;
}

interface MutableNodePeerListingRow extends NodePeerListingRow {
    lastSeenAt: Date;
    supersededAt: Date | null;
}

// The widest peer-listing statement binds five values per row. Keeping every read and write chunk at
// 1,000 rows stays well below PostgreSQL's 65,535 bind-parameter ceiling and avoids oversized tuple-IN
// expressions while preserving one caller-owned crawl transaction.
const PEER_LISTING_BATCH_SIZE = 1_000;

// Write workflows and state transitions
//
/**
 * Apply successful direct-crawl adjacency snapshots. Only sources represented by a snapshot are
 * reconciled, so a fetch failure or an unseen source cannot close its current edges. The caller must
 * anchor every source and target identity first and keep this operation in the crawl transaction.
 * Crawl runs are scheduled serially with a non-decreasing clock. Existing history supplies a source
 * watermark as an extra stale-write guard. An initial empty snapshot intentionally writes no edge row.
 */
export async function applyNodePeerListingSnapshots(
    db: Db,
    snapshots: readonly NodePeerListingSnapshot[],
): Promise<void> {
    if (snapshots.length === 0) return;

    const ordered = prepareSnapshots(snapshots);
    const sources = [...new Set(ordered.map((snapshot) => snapshot.source))];
    const desiredPairs = collectDesiredPairs(ordered);
    const watermarks = await loadSourceWatermarks(db, sources);
    const currentRows = await loadCurrentEdges(db, sources);
    const latestByPair = await loadLatestEdges(db, desiredPairs);
    const currentBySource = new Map<string, Map<string, MutableNodePeerListingRow>>();
    const persistedCurrentRows: MutableNodePeerListingRow[] = [];

    for (const row of currentRows) {
        const mutable = { ...row };
        persistedCurrentRows.push(mutable);
        currentEdgesForSource(currentBySource, row.sourceNodePublicKey).set(row.listedNodePublicKey, mutable);
        latestByPair.set(peerListingKey(row.sourceNodePublicKey, row.listedNodePublicKey), mutable);
    }

    const insertedRows: MutableNodePeerListingRow[] = [];
    for (const snapshot of ordered) {
        const watermark = watermarks.get(snapshot.source);
        if (watermark !== undefined && snapshot.observedAt.getTime() <= watermark.getTime()) continue;

        const current = currentEdgesForSource(currentBySource, snapshot.source);
        const remainingTargets = new Set(snapshot.desiredTargets);
        let wroteEdge = false;

        for (const [target, edge] of current) {
            if (remainingTargets.delete(target)) {
                if (edge.lastSeenAt.getTime() < snapshot.observedAt.getTime()) {
                    edge.lastSeenAt = snapshot.observedAt;
                    wroteEdge = true;
                }
                continue;
            }
            if (edge.lastSeenAt.getTime() < snapshot.observedAt.getTime()) {
                edge.supersededAt = snapshot.observedAt;
                current.delete(target);
                wroteEdge = true;
            }
        }

        for (const target of remainingTargets) {
            const key = peerListingKey(snapshot.source, target);
            const latest = latestByPair.get(key);
            if (latest !== undefined && !canOpenAfter(latest, snapshot.observedAt)) continue;

            const row: MutableNodePeerListingRow = {
                sourceNodePublicKey: snapshot.source,
                listedNodePublicKey: target,
                epochStart: snapshot.observedAt,
                lastSeenAt: snapshot.observedAt,
                supersededAt: null,
            };
            insertedRows.push(row);
            current.set(target, row);
            latestByPair.set(key, row);
            wroteEdge = true;
        }

        // An empty snapshot with no current edges writes no durable evidence, matching the historical
        // watermark behavior of the per-source workflow.
        if (wroteEdge) watermarks.set(snapshot.source, snapshot.observedAt);
    }

    const changedCurrentRows = persistedCurrentRows.filter(
        (row, index) =>
            row.lastSeenAt.getTime() !== currentRows[index]?.lastSeenAt.getTime() || row.supersededAt !== null,
    );
    await updateCurrentEdges(db, changedCurrentRows);
    await insertEdges(db, insertedRows);
}

// Private DB helpers
//
async function loadSourceWatermarks(db: Db, sources: readonly string[]): Promise<Map<string, Date>> {
    const watermark = sql`greatest(
        ${nodePeerListing.lastSeenAt},
        coalesce(${nodePeerListing.supersededAt}, ${nodePeerListing.lastSeenAt})
    )`.mapWith(nodePeerListing.lastSeenAt);
    const watermarks = new Map<string, Date>();
    for (const sourceChunk of chunks(sources, PEER_LISTING_BATCH_SIZE)) {
        const rows = await db
            .selectDistinctOn([nodePeerListing.sourceNodePublicKey], {
                sourceNodePublicKey: nodePeerListing.sourceNodePublicKey,
                watermark,
            })
            .from(nodePeerListing)
            .where(inArray(nodePeerListing.sourceNodePublicKey, sourceChunk))
            .orderBy(desc(nodePeerListing.sourceNodePublicKey), desc(watermark));
        for (const row of rows) watermarks.set(row.sourceNodePublicKey, row.watermark);
    }
    return watermarks;
}

async function loadCurrentEdges(db: Db, sources: readonly string[]): Promise<NodePeerListingRow[]> {
    const rows: NodePeerListingRow[] = [];
    for (const sourceChunk of chunks(sources, PEER_LISTING_BATCH_SIZE)) {
        rows.push(
            ...(await db
                .select()
                .from(nodePeerListing)
                .where(
                    and(
                        inArray(nodePeerListing.sourceNodePublicKey, sourceChunk),
                        isNull(nodePeerListing.supersededAt),
                    ),
                )
                .orderBy(
                    nodePeerListing.sourceNodePublicKey,
                    nodePeerListing.listedNodePublicKey,
                    nodePeerListing.epochStart,
                )
                .for('update')),
        );
    }
    return rows;
}

async function loadLatestEdges(
    db: Db,
    pairs: readonly (readonly [source: string, target: string])[],
): Promise<Map<string, NodePeerListingRow>> {
    const latestByPair = new Map<string, NodePeerListingRow>();
    for (const pairChunk of chunks(pairs, PEER_LISTING_BATCH_SIZE)) {
        const pairRows = sql.join(
            pairChunk.map(([source, target]) => sql`(${source}, ${target})`),
            sql`, `,
        );
        const rows = await db
            .selectDistinctOn([nodePeerListing.sourceNodePublicKey, nodePeerListing.listedNodePublicKey])
            .from(nodePeerListing)
            .where(
                sql`(${nodePeerListing.sourceNodePublicKey}, ${nodePeerListing.listedNodePublicKey}) in (${pairRows})`,
            )
            .orderBy(
                nodePeerListing.sourceNodePublicKey,
                nodePeerListing.listedNodePublicKey,
                desc(nodePeerListing.epochStart),
            );
        for (const row of rows) {
            latestByPair.set(peerListingKey(row.sourceNodePublicKey, row.listedNodePublicKey), row);
        }
    }
    return latestByPair;
}

async function updateCurrentEdges(db: Db, rows: readonly MutableNodePeerListingRow[]): Promise<void> {
    for (const rowChunk of chunks(rows, PEER_LISTING_BATCH_SIZE)) {
        const changes = sql.join(
            rowChunk.map(
                (row) =>
                    sql`(${row.sourceNodePublicKey}, ${row.listedNodePublicKey}, ${row.epochStart}::timestamptz, ${row.lastSeenAt}::timestamptz, ${row.supersededAt}::timestamptz)`,
            ),
            sql`, `,
        );
        await db.execute(sql`
            update public.node_peer_listing as listing
            set last_seen_at = changes.last_seen_at,
                superseded_at = changes.superseded_at
            from (values ${changes}) as changes(
                source_node_public_key,
                listed_node_public_key,
                epoch_start,
                last_seen_at,
                superseded_at
            )
            where listing.source_node_public_key = changes.source_node_public_key
                and listing.listed_node_public_key = changes.listed_node_public_key
                and listing.epoch_start = changes.epoch_start
        `);
    }
}

async function insertEdges(db: Db, rows: readonly MutableNodePeerListingRow[]): Promise<void> {
    const inserts: NodePeerListingInsert[] = [...rows]
        .sort(comparePeerListingRows)
        .map(({ sourceNodePublicKey, listedNodePublicKey, epochStart, lastSeenAt, supersededAt }) => ({
            sourceNodePublicKey,
            listedNodePublicKey,
            epochStart,
            lastSeenAt,
            supersededAt,
        }));
    for (const insertChunk of chunks(inserts, PEER_LISTING_BATCH_SIZE)) {
        await db.insert(nodePeerListing).values(insertChunk).onConflictDoNothing();
    }
}

// Private row builders and merge rules
//
function prepareSnapshots(snapshots: readonly NodePeerListingSnapshot[]): PreparedSnapshot[] {
    return snapshots
        .map((snapshot) => {
            const source = nodePublicKeyToString(snapshot.sourceNodePublicKey);
            return {
                source,
                desiredTargets: new Set(
                    snapshot.listedNodePublicKeys
                        .map(nodePublicKeyToString)
                        .filter((listedNodePublicKey) => listedNodePublicKey !== source),
                ),
                observedAt: snapshot.observedAt,
            };
        })
        .sort((left, right) => left.observedAt.getTime() - right.observedAt.getTime());
}

function collectDesiredPairs(snapshots: readonly PreparedSnapshot[]): [source: string, target: string][] {
    const pairs = new Map<string, [source: string, target: string]>();
    for (const snapshot of snapshots) {
        for (const target of snapshot.desiredTargets) {
            pairs.set(peerListingKey(snapshot.source, target), [snapshot.source, target]);
        }
    }
    return [...pairs.values()];
}

function currentEdgesForSource(
    currentBySource: Map<string, Map<string, MutableNodePeerListingRow>>,
    source: string,
): Map<string, MutableNodePeerListingRow> {
    const existing = currentBySource.get(source);
    if (existing !== undefined) return existing;
    const created = new Map<string, MutableNodePeerListingRow>();
    currentBySource.set(source, created);
    return created;
}

function canOpenAfter(latest: NodePeerListingRow, observedAt: Date): boolean {
    return latest.supersededAt !== null && observedAt.getTime() > latest.supersededAt.getTime();
}

function peerListingKey(source: string, target: string): string {
    return `${source}\0${target}`;
}

function comparePeerListingRows(left: NodePeerListingRow, right: NodePeerListingRow): number {
    return (
        left.sourceNodePublicKey.localeCompare(right.sourceNodePublicKey) ||
        left.listedNodePublicKey.localeCompare(right.listedNodePublicKey) ||
        left.epochStart.getTime() - right.epochStart.getTime()
    );
}

function* chunks<T>(rows: readonly T[], size: number): Generator<T[]> {
    for (let start = 0; start < rows.length; start += size) {
        yield rows.slice(start, start + size);
    }
}
