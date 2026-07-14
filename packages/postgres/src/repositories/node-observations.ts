import {
    decideNodeCoverage,
    firstObservationOrChanged,
    nodePublicKeyToString,
    observationProvenanceReplaces,
    type NodeCoverageObservation,
    type NodeObservation,
    type NodePeerListingSnapshot,
} from '@vhs-plus/domain';
import { desc, inArray, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { nodeCoverage, nodePruneEvent, nodeState, nodeVersion } from '../schema/index.ts';
import { applyNodeEndpoints, type DirectCrawlEndpoint, type NodeEndpointInsert } from './endpoints.ts';
import { insertNodeIdentities, toNodeAnchors } from './node-identities.ts';
import { applyNodePeerListingSnapshots } from './node-peer-listings.ts';

// Row and operation types
//
export type NodeVersionInsert = typeof nodeVersion.$inferInsert;
export type NodeStateInsert = typeof nodeState.$inferInsert;
type NodeCoverageInsert = typeof nodeCoverage.$inferInsert;
export type NodePruneEventInsert = typeof nodePruneEvent.$inferInsert;

// Primitive writes
//
// Changelog appenders. Callers decide whether a value changed. These only make replay idempotent on
// the (node, changed_at) primary key.
export async function appendNodeVersions(db: Db, rows: NodeVersionInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(nodeVersion).values(rows).onConflictDoNothing();
}

export async function appendNodeStates(db: Db, rows: NodeStateInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(nodeState).values(rows).onConflictDoNothing();
}

// Write workflows and state transitions
//
/**
 * Apply one crawl's node observations, direct endpoints, and successful direct-crawl peer snapshots in
 * one transaction. Peer targets are anchored even when discovery policy excluded their observations.
 * Version and state changelogs are appended only when changed, coverage updates the single current row
 * only for direct parsed readings (appending a prune event on a real count decrease), and only
 * first-hand direct endpoints are stored (appending an endpoint-change row on a real move).
 */
export async function recordNodeObservations(
    db: Db,
    observations: readonly NodeObservation[],
    directEndpoints: readonly DirectCrawlEndpoint[] = [],
    peerListings: readonly NodePeerListingSnapshot[] = [],
): Promise<void> {
    if (observations.length === 0 && directEndpoints.length === 0 && peerListings.length === 0) return;
    const endpointRows = toNodeEndpointRows(observations, directEndpoints);
    await db.transaction(async (tx) => {
        await insertNodeIdentities(
            tx,
            toNodeAnchors([
                ...observations.map((o) => ({ nodePublicKey: o.nodePublicKey, observedAt: o.observedAt })),
                ...peerListings.flatMap((snapshot) => [
                    { nodePublicKey: snapshot.sourceNodePublicKey, observedAt: snapshot.observedAt },
                    ...snapshot.listedNodePublicKeys.map((nodePublicKey) => ({
                        nodePublicKey,
                        observedAt: snapshot.observedAt,
                    })),
                ]),
            ]),
        );

        const keys = [...new Set(observations.map((o) => nodePublicKeyToString(o.nodePublicKey)))];
        const latest = await loadLatestNodeChangelogs(tx, keys);

        await appendNodeVersions(tx, changedNodeVersionRows(observations, latest.versions));
        await appendNodeStates(tx, changedNodeStateRows(observations, latest.states));
        await applyNodePeerListingSnapshots(tx, peerListings);
        await applyNodeCoverage(tx, observations.map(toCoverageObservation));
        // Endpoints are anchored by the identity insert above, so they must be applied after it.
        await applyNodeEndpoints(tx, endpointRows);
    });
}

// Private DB helpers
//
/** The latest persisted version per node carries its provenance so a listing cannot downgrade it. */
interface LatestNodeVersion {
    readonly version: string;
    readonly direct: boolean;
}

interface LatestNodeChangelogValues {
    readonly versions: ReadonlyMap<string, LatestNodeVersion>;
    readonly states: ReadonlyMap<string, string>;
}

async function loadLatestNodeChangelogs(db: Db, keys: readonly string[]): Promise<LatestNodeChangelogValues> {
    if (keys.length === 0) {
        return { versions: new Map(), states: new Map() };
    }
    const versionRows = await db
        .selectDistinctOn([nodeVersion.nodePublicKey], {
            key: nodeVersion.nodePublicKey,
            version: nodeVersion.version,
            direct: nodeVersion.direct,
        })
        .from(nodeVersion)
        .where(inArray(nodeVersion.nodePublicKey, keys))
        .orderBy(nodeVersion.nodePublicKey, desc(nodeVersion.changedAt));
    const stateRows = await db
        .selectDistinctOn([nodeState.nodePublicKey], {
            key: nodeState.nodePublicKey,
            serverState: nodeState.serverState,
        })
        .from(nodeState)
        .where(inArray(nodeState.nodePublicKey, keys))
        .orderBy(nodeState.nodePublicKey, desc(nodeState.changedAt));
    return {
        versions: new Map(versionRows.map((r) => [r.key, { version: r.version, direct: r.direct }])),
        states: new Map(stateRows.map((r) => [r.key, r.serverState])),
    };
}

/**
 * Apply coverage observations against each node's single current row. The domain decides
 * ({@link decideNodeCoverage}): only a direct reading with fully parsed coverage updates the current row
 * (and its `last_observed_at`), and a strict ledger-count decrease also appends one forever prune event.
 * Second-hand listings and direct responses without parsed coverage leave the row untouched. A batch is
 * folded in observation-time order so several sightings for one node compare each new reading against the
 * previous accepted state, and prune events are keyed by (node, observed_at) so replay is idempotent. The
 * caller anchors the node identities before this runs.
 */
async function applyNodeCoverage(db: Db, observations: readonly NodeCoverageObservation[]): Promise<void> {
    if (observations.length === 0) return;

    const ordered = [...observations].sort((a, b) => a.observedAt.getTime() - b.observedAt.getTime());
    const keys = [...new Set(ordered.map((o) => nodePublicKeyToString(o.nodePublicKey)))];
    const currentRows = await db
        .select({ nodePublicKey: nodeCoverage.nodePublicKey, ledgerCount: nodeCoverage.ledgerCount })
        .from(nodeCoverage)
        .where(inArray(nodeCoverage.nodePublicKey, keys));
    const currentByKey = new Map<string, number>(currentRows.map((r) => [r.nodePublicKey, r.ledgerCount]));

    // Fold sequentially so a batch behaves like the same observations applied one crawl at a time. The
    // current row is last-wins per node. Every accepted decrease still appends its own prune event.
    const stateByKey = new Map<string, NodeCoverageInsert>();
    const pruneRows: NodePruneEventInsert[] = [];
    for (const obs of ordered) {
        const key = nodePublicKeyToString(obs.nodePublicKey);
        const currentLedgerCount = currentByKey.get(key);
        const decision = decideNodeCoverage(
            currentLedgerCount === undefined ? undefined : { ledgerCount: currentLedgerCount },
            obs,
        );
        if (decision.kind === 'skip') continue;
        stateByKey.set(key, {
            nodePublicKey: key,
            oldestLedger: decision.state.oldestLedger,
            ledgerRanges: decision.state.ledgerRanges,
            newestLedger: decision.state.newestLedger,
            ledgerCount: decision.state.ledgerCount,
            lastObservedAt: decision.state.lastObservedAt,
        });
        currentByKey.set(key, decision.state.ledgerCount);
        if (decision.prune !== null) {
            pruneRows.push({
                nodePublicKey: key,
                observedAt: decision.prune.observedAt,
                previousLedgerCount: decision.prune.previousLedgerCount,
                newLedgerCount: decision.prune.newLedgerCount,
                oldestLedger: decision.prune.oldestLedger,
            });
        }
    }

    if (pruneRows.length > 0) {
        await db.insert(nodePruneEvent).values(pruneRows).onConflictDoNothing();
    }
    const stateRows = [...stateByKey.values()];
    if (stateRows.length > 0) {
        await db
            .insert(nodeCoverage)
            .values(stateRows)
            .onConflictDoUpdate({
                target: nodeCoverage.nodePublicKey,
                set: {
                    oldestLedger: sql`excluded.oldest_ledger`,
                    ledgerRanges: sql`excluded.ledger_ranges`,
                    newestLedger: sql`excluded.newest_ledger`,
                    ledgerCount: sql`excluded.ledger_count`,
                    lastObservedAt: sql`excluded.last_observed_at`,
                },
            });
    }
}

// Private row builders and merge rules
//
/** Build the endpoint upsert rows for the direct endpoints, timing each by its node's observation. */
function toNodeEndpointRows(
    observations: readonly NodeObservation[],
    directEndpoints: readonly DirectCrawlEndpoint[],
): NodeEndpointInsert[] {
    if (directEndpoints.length === 0) return [];
    const observedAtByKey = new Map(observations.map((o) => [nodePublicKeyToString(o.nodePublicKey), o.observedAt]));
    return directEndpoints.map((endpoint) => {
        const key = nodePublicKeyToString(endpoint.nodePublicKey);
        const observedAt = observedAtByKey.get(key);
        if (observedAt === undefined) {
            throw new Error(`direct endpoint ${key} requires a matching node observation`);
        }
        return { nodePublicKey: key, ip: endpoint.ip, peerPort: endpoint.peerPort, lastSeen: observedAt };
    });
}

function changedNodeVersionRows(
    observations: readonly NodeObservation[],
    latestVersions: ReadonlyMap<string, LatestNodeVersion>,
): NodeVersionInsert[] {
    const memory = new Map(latestVersions);
    const rows: NodeVersionInsert[] = [];
    for (const obs of observations) {
        if (obs.version == null) {
            continue;
        }
        const key = nodePublicKeyToString(obs.nodePublicKey);
        // Only fold in a write the rule accepts. When a listing is rejected, the current direct
        // value stays authoritative in memory, so a later observation in this batch still compares
        // against it (never against the rejected listing).
        if (!nodeVersionChanges(memory.get(key), obs.version, obs.direct)) {
            continue;
        }
        rows.push({ nodePublicKey: key, changedAt: obs.observedAt, version: obs.version, direct: obs.direct });
        memory.set(key, { version: obs.version, direct: obs.direct });
    }
    return rows;
}

/**
 * Version provenance rule: the changelog-append gate ({@link firstObservationOrChanged}) composed
 * with the shared direct-beats-listed verdict ({@link observationProvenanceReplaces}), so a stale
 * peer listing never overwrites a directly observed version (a false downgrade). A node seen
 * directly and then only in listings therefore freezes its version at the last directly observed
 * value until it is reached directly again (see DOCS 5.1 and 6.5).
 */
function nodeVersionChanges(current: LatestNodeVersion | undefined, version: string, direct: boolean): boolean {
    return firstObservationOrChanged(current?.version, version) && observationProvenanceReplaces(current, { direct });
}

function changedNodeStateRows(
    observations: readonly NodeObservation[],
    latestStates: ReadonlyMap<string, string>,
): NodeStateInsert[] {
    const memory = new Map(latestStates);
    const rows: NodeStateInsert[] = [];
    for (const obs of observations) {
        if (obs.serverState == null) {
            continue;
        }
        const key = nodePublicKeyToString(obs.nodePublicKey);
        if (firstObservationOrChanged(memory.get(key), obs.serverState)) {
            rows.push({ nodePublicKey: key, changedAt: obs.observedAt, serverState: obs.serverState });
        }
        memory.set(key, obs.serverState);
    }
    return rows;
}

function toCoverageObservation(o: NodeObservation): NodeCoverageObservation {
    return {
        nodePublicKey: o.nodePublicKey,
        observedAt: o.observedAt,
        direct: o.direct,
        oldestLedger: o.oldestLedger ?? null,
        newestLedger: o.newestLedger ?? null,
        ledgerRanges: o.ledgerRanges ?? null,
        ledgerCount: o.ledgerCount ?? null,
    };
}
