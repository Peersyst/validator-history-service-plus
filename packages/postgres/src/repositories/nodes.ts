import {
    decideNodeCoverage,
    firstObservationOrChanged,
    keepEarliestFirstSeenByKey,
    nodePublicKeyToString,
    type NodeCoverageEpoch,
    type NodeCoverageObservation,
    type NodeObservation,
    type NodeStateObservation,
    type NodeVersionObservation,
} from '@vhs-plus/domain';
import { and, desc, eq, inArray, isNull, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { node, nodeCoverage, nodeGeo, nodeProbe, nodeState, nodeVersion } from '../schema/index.ts';

// Row and operation types
//
export type NodeInsert = typeof node.$inferInsert;
export type NodeVersionInsert = typeof nodeVersion.$inferInsert;
export type NodeStateInsert = typeof nodeState.$inferInsert;
export type NodeGeoInsert = typeof nodeGeo.$inferInsert;
export type NodeCoverageInsert = typeof nodeCoverage.$inferInsert;
export type NodeProbeInsert = typeof nodeProbe.$inferInsert;

// Persistence projections
//
/** Persistence projection: a domain version observation to its `node_version` changelog row. */
export function toNodeVersionRow(o: NodeVersionObservation): NodeVersionInsert {
    return { nodePublicKey: nodePublicKeyToString(o.nodePublicKey), changedAt: o.observedAt, version: o.version };
}

/** Persistence projection: a domain state observation to its `node_state` changelog row. */
export function toNodeStateRow(o: NodeStateObservation): NodeStateInsert {
    return {
        nodePublicKey: nodePublicKeyToString(o.nodePublicKey),
        changedAt: o.observedAt,
        serverState: o.serverState,
    };
}

/**
 * Persistence projection: the node identity anchors implied by a batch of node observations. Any
 * observation type that carries a key and a time qualifies. The earliest-first-seen rule lives in
 * the domain ({@link keepEarliestFirstSeenByKey}).
 */
export function toNodeAnchors(
    observations: readonly {
        readonly nodePublicKey: NodeVersionObservation['nodePublicKey'];
        readonly observedAt: Date;
    }[],
): NodeInsert[] {
    return [
        ...keepEarliestFirstSeenByKey(
            observations.map((o) => ({ publicKey: nodePublicKeyToString(o.nodePublicKey), firstSeen: o.observedAt })),
            (i) => i.publicKey,
        ),
    ];
}

// Primitive writes
//
export async function insertNodeIdentities(db: Db, rows: NodeInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(node).values(rows).onConflictDoNothing();
}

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

export async function appendNodeGeo(db: Db, rows: NodeGeoInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(nodeGeo).values(rows).onConflictDoNothing();
}

export async function insertNodeProbe(db: Db, rows: NodeProbeInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(nodeProbe).values(rows).onConflictDoNothing();
}

// Write workflows and state transitions
//
export async function recordNodeVersionObservations(
    db: Db,
    observations: readonly NodeVersionObservation[],
): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        await insertNodeIdentities(tx, toNodeAnchors(observations));
        await appendNodeVersions(tx, observations.map(toNodeVersionRow));
    });
}

export async function recordNodeStateObservations(
    db: Db,
    observations: readonly NodeStateObservation[],
): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        await insertNodeIdentities(tx, toNodeAnchors(observations));
        await appendNodeStates(tx, observations.map(toNodeStateRow));
    });
}

/**
 * Apply one crawl's node observations as one node-coverage write. Version and state changelog rows
 * are appended only when they differ from the latest persisted value, while ledger coverage is
 * applied against the current open coverage epoch.
 */
export async function recordNodeObservations(db: Db, observations: readonly NodeObservation[]): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        await insertNodeIdentities(
            tx,
            toNodeAnchors(observations.map((o) => ({ nodePublicKey: o.publicKey, observedAt: o.observedAt }))),
        );

        const keys = [...new Set(observations.map((o) => nodePublicKeyToString(o.publicKey)))];
        const latest = await loadLatestNodeChangelogs(tx, keys);

        await appendNodeVersions(tx, changedNodeVersionRows(observations, latest.versions));
        await appendNodeStates(tx, changedNodeStateRows(observations, latest.states));
        await applyNodeCoverage(tx, observations.map(toCoverageObservation), { insertAnchors: false });
    });
}

/**
 * Apply one crawl's coverage observations against each node's current epoch in a single transaction:
 * insert a first epoch, update the current row in place, or supersede it and open a new prune epoch.
 * The domain decides ({@link decideNodeCoverage}). This only executes the verdict. Pruning is rare,
 * so the few supersedes run one by one (each carries its own observation time), while the common
 * insert/update path is one batched upsert keyed on the `(node, epoch_start)` primary key.
 */
export async function recordNodeCoverage(db: Db, observations: readonly NodeCoverageObservation[]): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        await applyNodeCoverage(tx, observations, { insertAnchors: true });
    });
}

// Private DB helpers
//
interface LatestNodeChangelogValues {
    readonly versions: ReadonlyMap<string, string>;
    readonly states: ReadonlyMap<string, string>;
}

async function loadLatestNodeChangelogs(db: Db, keys: readonly string[]): Promise<LatestNodeChangelogValues> {
    if (keys.length === 0) {
        return { versions: new Map(), states: new Map() };
    }
    const versionRows = await db
        .selectDistinctOn([nodeVersion.nodePublicKey], { key: nodeVersion.nodePublicKey, version: nodeVersion.version })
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
        versions: new Map(versionRows.map((r) => [r.key, r.version])),
        states: new Map(stateRows.map((r) => [r.key, r.serverState])),
    };
}

async function applyNodeCoverage(
    db: Db,
    observations: readonly NodeCoverageObservation[],
    opts: { readonly insertAnchors: boolean },
): Promise<void> {
    if (observations.length === 0) return;
    if (opts.insertAnchors) {
        await insertNodeIdentities(db, toNodeAnchors(observations));
    }

    const keys = [...new Set(observations.map((o) => nodePublicKeyToString(o.nodePublicKey)))];
    const currentRows = await db
        .select()
        .from(nodeCoverage)
        .where(and(inArray(nodeCoverage.nodePublicKey, keys), isNull(nodeCoverage.supersededAt)));
    const currentByKey = new Map(currentRows.map((r) => [r.nodePublicKey, r]));

    const supersedes: Array<{ key: string; at: Date }> = [];
    const rows: NodeCoverageInsert[] = [];
    for (const obs of observations) {
        const key = nodePublicKeyToString(obs.nodePublicKey);
        const current = currentByKey.get(key);
        const decision = decideNodeCoverage(current, obs);
        switch (decision.kind) {
            case 'insert':
                rows.push(epochRow(key, obs.observedAt, decision.epoch));
                break;
            case 'open-epoch':
                supersedes.push({ key, at: obs.observedAt });
                rows.push(epochRow(key, obs.observedAt, decision.epoch));
                break;
            case 'update':
                if (current === undefined) break; // unreachable: 'update' implies a current row
                rows.push({
                    nodePublicKey: key,
                    epochStart: current.epochStart,
                    oldestLedger: decision.patch.oldestLedger ?? current.oldestLedger,
                    ledgerRanges: decision.patch.ledgerRanges ?? current.ledgerRanges,
                    newestLedger: decision.patch.newestLedger,
                    ledgerCount: decision.patch.ledgerCount,
                    lastSeenAt: obs.observedAt,
                    supersededAt: null,
                });
                break;
        }
    }

    // Close pruned epochs before inserting their replacements, so the one-open-row index never
    // sees two open rows for the same node.
    for (const s of supersedes) {
        await db
            .update(nodeCoverage)
            .set({ supersededAt: s.at })
            .where(and(eq(nodeCoverage.nodePublicKey, s.key), isNull(nodeCoverage.supersededAt)));
    }

    await db
        .insert(nodeCoverage)
        .values(rows)
        .onConflictDoUpdate({
            target: [nodeCoverage.nodePublicKey, nodeCoverage.epochStart],
            set: {
                oldestLedger: sql`excluded.oldest_ledger`,
                ledgerRanges: sql`excluded.ledger_ranges`,
                newestLedger: sql`excluded.newest_ledger`,
                ledgerCount: sql`excluded.ledger_count`,
                lastSeenAt: sql`excluded.last_seen_at`,
            },
        });
}

// Private row builders and merge rules
//
function changedNodeVersionRows(
    observations: readonly NodeObservation[],
    latestVersions: ReadonlyMap<string, string>,
): NodeVersionInsert[] {
    const memory = new Map(latestVersions);
    const rows: NodeVersionInsert[] = [];
    for (const obs of observations) {
        if (obs.version == null) {
            continue;
        }
        const key = nodePublicKeyToString(obs.publicKey);
        if (firstObservationOrChanged(memory.get(key), obs.version)) {
            rows.push({ nodePublicKey: key, changedAt: obs.observedAt, version: obs.version });
        }
        memory.set(key, obs.version);
    }
    return rows;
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
        const key = nodePublicKeyToString(obs.publicKey);
        if (firstObservationOrChanged(memory.get(key), obs.serverState)) {
            rows.push({ nodePublicKey: key, changedAt: obs.observedAt, serverState: obs.serverState });
        }
        memory.set(key, obs.serverState);
    }
    return rows;
}

function toCoverageObservation(o: NodeObservation): NodeCoverageObservation {
    return {
        nodePublicKey: o.publicKey,
        observedAt: o.observedAt,
        direct: o.direct,
        oldestLedger: o.oldestLedger ?? null,
        newestLedger: o.newestLedger ?? null,
        ledgerRanges: o.ledgerRanges ?? null,
        ledgerCount: o.ledgerCount ?? null,
    };
}

function epochRow(key: string, observedAt: Date, epoch: NodeCoverageEpoch): NodeCoverageInsert {
    return {
        nodePublicKey: key,
        epochStart: observedAt,
        oldestLedger: epoch.oldestLedger,
        ledgerRanges: epoch.ledgerRanges,
        newestLedger: epoch.newestLedger,
        ledgerCount: epoch.ledgerCount,
        lastSeenAt: observedAt,
        supersededAt: null,
    };
}
