import {
    decideNodeCoverage,
    decideNodeGeoChange,
    firstObservationOrChanged,
    keepEarliestFirstSeenByKey,
    nodeConnectionSessionIdToNumber,
    nodePublicKeyToString,
    observationProvenanceReplaces,
    parseNodeConnectionSessionId,
    Result,
    type NodeConnectionCloseReason,
    type NodeConnectionSessionClose,
    type NodeConnectionSessionId,
    type NodeConnectionSessionStart,
    type NodeCoverageEpoch,
    type NodeCoverageObservation,
    type NodeGeoLatest,
    type NodeGeoObservation,
    type NodeObservation,
    type NodePeerListingSnapshot,
    type NodeProbeObservation,
    type NodePublicKey,
} from '@vhs-plus/domain';
import { makeProbeRejectedEvent, ProbeRejectedReason } from '@vhs-plus/facts';
import { and, desc, eq, inArray, isNull, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { probePartitionDdl, probePartitionName, probePartitionStart, retainedRawLowerBound } from '../probe-partitioning.ts';
import {
    node,
    nodeConnectionSession,
    nodeCoverage,
    nodeGeo,
    nodeProbe,
    nodeState,
    nodeVersion,
} from '../schema/index.ts';
import { upsertNodeEndpoints, type DirectCrawlEndpoint, type NodeEndpointInsert } from './endpoints.ts';
import { applyNodePeerListingSnapshots } from './node-peer-listings.ts';
import { recordCollectorEvents } from './ops.ts';

// Row and operation types
//
export type NodeInsert = typeof node.$inferInsert;
export type NodeVersionInsert = typeof nodeVersion.$inferInsert;
export type NodeStateInsert = typeof nodeState.$inferInsert;
export type NodeGeoInsert = typeof nodeGeo.$inferInsert;
type NodeCoverageRow = typeof nodeCoverage.$inferSelect;
export type NodeProbeInsert = typeof nodeProbe.$inferInsert;
export type NodeConnectionSessionInsert = typeof nodeConnectionSession.$inferInsert;

/** Result of opening one node connection session, carrying the id of any superseded stale open row. */
export interface OpenedNodeConnectionSession {
    readonly sessionId: NodeConnectionSessionId;
    readonly supersededSessionId: NodeConnectionSessionId | null;
}

// Persistence projections
//
/**
 * Persistence projection: the node identity anchors implied by a batch of node observations. Any
 * observation type that carries a key and a time qualifies. The earliest-first-seen rule lives in
 * the domain ({@link keepEarliestFirstSeenByKey}).
 */
export function toNodeAnchors(
    observations: readonly {
        readonly nodePublicKey: NodePublicKey;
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

/** Persistence projection: a domain session start to its `node_connection_session` insert row. */
export function toNodeConnectionSessionStartRow(start: NodeConnectionSessionStart): NodeConnectionSessionInsert {
    return {
        nodePublicKey: nodePublicKeyToString(start.nodePublicKey),
        endpointUrl: start.endpointUrl,
        openedAt: start.openedAt,
    };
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

/** Insert one open session row and return its parsed id so the caller can close that exact session. */
export async function insertNodeConnectionSession(
    db: Db,
    row: NodeConnectionSessionInsert,
): Promise<NodeConnectionSessionId> {
    const rows = await db
        .insert(nodeConnectionSession)
        .values(row)
        .returning({ sessionId: nodeConnectionSession.sessionId });
    const inserted = rows[0];
    if (inserted === undefined) {
        throw new Error('insertNodeConnectionSession did not return a session id');
    }

    return toNodeConnectionSessionId(inserted.sessionId);
}

/** Close one session by id, only if it is still open, so a repeated close stays a no-op. */
export async function closeNodeConnectionSession(db: Db, close: NodeConnectionSessionClose): Promise<void> {
    await db
        .update(nodeConnectionSession)
        .set({ closedAt: close.closedAt, closeReason: close.reason, closeCode: close.closeCode })
        .where(
            and(
                eq(nodeConnectionSession.sessionId, nodeConnectionSessionIdToNumber(close.sessionId)),
                isNull(nodeConnectionSession.closedAt),
            ),
        );
}

/**
 * Close every open session in one write, returning the closed count. Startup cleanup uses reason
 * `observer_restart`. Shutdown uses `observer_shutdown` so it fits the signal-handler budget
 * regardless of session count.
 */
export async function closeOpenNodeConnectionSessions(
    db: Db,
    args: { readonly closedAt: Date; readonly reason: NodeConnectionCloseReason },
): Promise<number> {
    const closed = await db
        .update(nodeConnectionSession)
        .set({ closedAt: args.closedAt, closeReason: args.reason })
        .where(isNull(nodeConnectionSession.closedAt))
        .returning({ sessionId: nodeConnectionSession.sessionId });

    return closed.length;
}

// Write workflows and state transitions
//
/**
 * Apply one crawl's node observations, direct endpoints, and successful direct-crawl peer snapshots in
 * one transaction. Peer targets are anchored even when discovery policy excluded their observations.
 * Version and state changelogs are appended only when changed, coverage is applied against its current
 * epoch, and only first-hand direct endpoints are stored.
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
                ...observations.map((o) => ({ nodePublicKey: o.publicKey, observedAt: o.observedAt })),
                ...peerListings.flatMap((snapshot) => [
                    { nodePublicKey: snapshot.sourceNodePublicKey, observedAt: snapshot.observedAt },
                    ...snapshot.listedNodePublicKeys.map((nodePublicKey) => ({
                        nodePublicKey,
                        observedAt: snapshot.observedAt,
                    })),
                ]),
            ]),
        );

        const keys = [...new Set(observations.map((o) => nodePublicKeyToString(o.publicKey)))];
        const latest = await loadLatestNodeChangelogs(tx, keys);

        await appendNodeVersions(tx, changedNodeVersionRows(observations, latest.versions));
        await appendNodeStates(tx, changedNodeStateRows(observations, latest.states));
        await applyNodePeerListingSnapshots(tx, peerListings);
        await applyNodeCoverage(tx, observations.map(toCoverageObservation));
        // Endpoints are anchored by the identity insert above, so they must be upserted after it.
        await upsertNodeEndpoints(tx, endpointRows);
    });
}

/**
 * Record one node geo reading. In one transaction: anchor the identity (FK backstop, a probe/stream can
 * see a node before a crawl retry persists it), read the node's latest geo row, apply
 * {@link decideNodeGeoChange}, and append only when it is a change (no latest, IP change, or geo change).
 * `markGeoChecked` is a separate call so a no-change reading still stamps its check.
 */
export async function recordNodeGeo(db: Db, observation: NodeGeoObservation): Promise<void> {
    await db.transaction(async (tx) => {
        await insertNodeIdentities(
            tx,
            toNodeAnchors([{ nodePublicKey: observation.nodePublicKey, observedAt: observation.observedAt }]),
        );
        const latest = await loadLatestNodeGeo(tx, nodePublicKeyToString(observation.nodePublicKey));
        if (!decideNodeGeoChange(latest, observation).append) return;
        await appendNodeGeo(tx, [toNodeGeoRow(observation)]);
    });
}

/**
 * Persist one batch of probe sample rows. Anchors node identities, drops any observation older than the
 * retained-raw lower bound (the shared boundary from probe-partitioning, the same one the compaction drop
 * uses, so the guard can never admit a row the drop already removed), ensures a partition per distinct
 * covering hour, then inserts. Stale drops are recorded as `stale_observation` collector events directly
 * (not re-enqueued through the writer). Insert stays idempotent on (node_public_key, observed_at): a
 * same-ms collision keeps the first row. Empty batch returns early.
 */
export async function recordNodeProbes(
    db: Db,
    observations: readonly NodeProbeObservation[],
    opts: { readonly now: Date; readonly hotWindowMs: number },
): Promise<void> {
    if (observations.length === 0) return;
    const lowerBound = retainedRawLowerBound(opts.now, opts.hotWindowMs);
    const admitted: NodeProbeObservation[] = [];
    const stale: NodeProbeObservation[] = [];
    for (const observation of observations) {
        // Admit at or after the boundary; anything strictly older targets an already-dropped partition.
        if (observation.observedAt.getTime() < lowerBound.getTime()) {
            stale.push(observation);
        } else {
            admitted.push(observation);
        }
    }
    await db.transaction(async (tx) => {
        if (stale.length > 0) {
            await recordCollectorEvents(
                tx,
                stale.map((observation) => staleProbeEvent(observation, opts.now)),
            );
        }
        if (admitted.length === 0) return;
        await insertNodeIdentities(
            tx,
            toNodeAnchors(admitted.map((o) => ({ nodePublicKey: o.nodePublicKey, observedAt: o.observedAt }))),
        );
        await ensureProbePartitions(
            tx,
            admitted.map((o) => o.observedAt),
        );
        await insertNodeProbe(tx, admitted.map(toNodeProbeRow));
    });
}

/**
 * Open one node connection session in a single transaction: anchor the node identity (a stream can
 * connect before a crawl persistence retry finishes), close any stale open row as superseded, then
 * insert the new open session. A still-open row here can only be a lost close write, because one
 * deployment owns the database and the supervisor never opens a node already in its active map.
 * Without closing the stale row, a lost close would block that node's reconnection until observer
 * restart. The superseded id is returned so the caller can log and emit a diagnostic event. The
 * partial unique index stays the integrity backstop inside the transaction.
 */
export async function openNodeConnectionSession(
    db: Db,
    start: NodeConnectionSessionStart,
): Promise<OpenedNodeConnectionSession> {
    return db.transaction(async (tx) => {
        await insertNodeIdentities(
            tx,
            toNodeAnchors([{ nodePublicKey: start.nodePublicKey, observedAt: start.openedAt }]),
        );

        const superseded = await tx
            .update(nodeConnectionSession)
            .set({ closedAt: start.openedAt, closeReason: 'superseded' })
            .where(
                and(
                    eq(nodeConnectionSession.nodePublicKey, nodePublicKeyToString(start.nodePublicKey)),
                    isNull(nodeConnectionSession.closedAt),
                ),
            )
            .returning({ sessionId: nodeConnectionSession.sessionId });

        const sessionId = await insertNodeConnectionSession(tx, toNodeConnectionSessionStartRow(start));
        const supersededRow = superseded[0];

        return {
            sessionId,
            supersededSessionId:
                supersededRow === undefined ? null : toNodeConnectionSessionId(supersededRow.sessionId),
        };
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
 * Apply coverage observations against each node's current epoch: insert a first epoch, update the
 * current row in place, or supersede it and open a new prune epoch. The domain decides
 * ({@link decideNodeCoverage}). This only executes the verdict. Pruning is rare, so the few
 * supersedes run one by one (each carries its own observation time), while the common insert/update
 * path is one batched upsert keyed on the `(node, epoch_start)` primary key. The caller anchors the
 * node identities before this runs.
 */
async function applyNodeCoverage(db: Db, observations: readonly NodeCoverageObservation[]): Promise<void> {
    if (observations.length === 0) return;

    const keys = [...new Set(observations.map((o) => nodePublicKeyToString(o.nodePublicKey)))];
    const currentRows = await db
        .select()
        .from(nodeCoverage)
        .where(and(inArray(nodeCoverage.nodePublicKey, keys), isNull(nodeCoverage.supersededAt)));
    const currentByKey = new Map<string, NodeCoverageRow>(currentRows.map((r) => [r.nodePublicKey, r]));

    // Fold sequentially: each decision becomes the node's in-memory current row, so a batch that
    // carries several observations for one node behaves like the same observations applied one
    // crawl at a time. Pending rows are keyed by the (node, epoch_start) primary key with
    // last-wins, so the single upsert below never touches one row twice.
    const rowKey = (key: string, epochStart: Date): string => `${key}|${epochStart.getTime()}`;
    const supersedes: Array<{ key: string; at: Date }> = [];
    const rowsByPk = new Map<string, NodeCoverageRow>();
    for (const obs of observations) {
        const key = nodePublicKeyToString(obs.nodePublicKey);
        const current = currentByKey.get(key);
        const decision = decideNodeCoverage(current, obs);
        let next: NodeCoverageRow;
        switch (decision.kind) {
            case 'insert':
                next = epochRow(key, obs.observedAt, decision.epoch);
                break;
            case 'open-epoch': {
                supersedes.push({ key, at: obs.observedAt });
                // A current row synthesized earlier in this batch is not in the database yet, so
                // the supersede UPDATE below cannot close it. Close the pending row directly.
                const pending = current === undefined ? undefined : rowsByPk.get(rowKey(key, current.epochStart));
                if (pending !== undefined) {
                    rowsByPk.set(rowKey(key, pending.epochStart), { ...pending, supersededAt: obs.observedAt });
                }
                next = epochRow(key, obs.observedAt, decision.epoch);
                break;
            }
            case 'update':
                if (current === undefined) continue; // unreachable: 'update' implies a current row
                next = {
                    nodePublicKey: key,
                    epochStart: current.epochStart,
                    oldestLedger: decision.patch.oldestLedger ?? current.oldestLedger,
                    ledgerRanges: decision.patch.ledgerRanges ?? current.ledgerRanges,
                    newestLedger: decision.patch.newestLedger,
                    ledgerCount: decision.patch.ledgerCount,
                    lastSeenAt: obs.observedAt,
                    supersededAt: null,
                };
                break;
        }
        currentByKey.set(key, next);
        rowsByPk.set(rowKey(key, next.epochStart), next);
    }
    const rows = [...rowsByPk.values()];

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

/** The node's latest persisted geo row in the shape {@link decideNodeGeoChange} compares, or null. */
async function loadLatestNodeGeo(db: Db, key: string): Promise<NodeGeoLatest> {
    const rows = await db
        .select({
            ip: nodeGeo.ip,
            lat: nodeGeo.lat,
            lon: nodeGeo.lon,
            country: nodeGeo.country,
            countryCode: nodeGeo.countryCode,
            region: nodeGeo.region,
            regionCode: nodeGeo.regionCode,
        })
        .from(nodeGeo)
        .where(eq(nodeGeo.nodePublicKey, key))
        .orderBy(desc(nodeGeo.changedAt))
        .limit(1);
    return rows[0] ?? null;
}

/**
 * Create every hourly partition covering a probe batch before insert, deduped by hour. A batch can
 * straddle an hour boundary at the flush cadence, so more than one may be needed. The `to_regclass`
 * catalog probe is the only cache: nothing is held across calls, so a restart stays correct, and a warm
 * hour is one probe and zero DDL.
 */
async function ensureProbePartitions(db: Db, observedAts: readonly Date[]): Promise<void> {
    const starts = new Map<number, Date>();
    for (const observedAt of observedAts) {
        const start = probePartitionStart(observedAt);
        starts.set(start.getTime(), start);
    }
    for (const start of starts.values()) {
        const name = probePartitionName(start);
        const probe = await db.execute(sql`select to_regclass(${`public.${name}`}) as reg`);
        const reg = (probe.rows[0] as { reg: string | null } | undefined)?.reg;
        if (reg != null) continue;
        await db.execute(sql.raw(probePartitionDdl(start)));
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
    const observedAtByKey = new Map(observations.map((o) => [nodePublicKeyToString(o.publicKey), o.observedAt]));
    return directEndpoints.map((endpoint) => {
        const key = nodePublicKeyToString(endpoint.nodePublicKey);
        const observedAt = observedAtByKey.get(key);
        if (observedAt === undefined) {
            throw new Error(`direct endpoint ${key} requires a matching node observation`);
        }
        return { nodePublicKey: key, ip: endpoint.ip, port: endpoint.peerPort, lastSeen: observedAt };
    });
}

/** Persistence projection: a domain geo observation to its `node_geo` insert row. */
function toNodeGeoRow(o: NodeGeoObservation): NodeGeoInsert {
    return {
        nodePublicKey: nodePublicKeyToString(o.nodePublicKey),
        changedAt: o.observedAt,
        ip: o.ip,
        lat: o.lat,
        lon: o.lon,
        country: o.country,
        countryCode: o.countryCode,
        region: o.region,
        regionCode: o.regionCode,
    };
}

/** Persistence projection: a domain probe observation to its `node_probe` insert row. */
function toNodeProbeRow(o: NodeProbeObservation): NodeProbeInsert {
    return {
        nodePublicKey: nodePublicKeyToString(o.nodePublicKey),
        observedAt: o.observedAt,
        rttMs: o.rttMs,
        result: o.result,
    };
}

/** The stale-drop diagnostic payload for a probe observation the admission guard rejected. */
function staleProbeEvent(o: NodeProbeObservation, at: Date) {
    return makeProbeRejectedEvent({
        observedAt: at,
        subject: nodePublicKeyToString(o.nodePublicKey),
        reason: ProbeRejectedReason.staleObservation,
    }).payload;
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
        const key = nodePublicKeyToString(obs.publicKey);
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

function epochRow(key: string, observedAt: Date, epoch: NodeCoverageEpoch): NodeCoverageRow {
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

function toNodeConnectionSessionId(raw: number): NodeConnectionSessionId {
    const parsed = parseNodeConnectionSessionId(raw);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}
