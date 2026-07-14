import { nodePublicKeyToString, type NodeProbeObservation } from '@vhs-plus/domain';
import { makeProbeRejectedEvent, ProbeRejectedReason } from '@vhs-plus/facts';
import type { Db } from '../db.ts';
import {
    probePartitionDdl,
    probePartitionName,
    probePartitionStart,
    probeWritableLowerBound,
} from '../probe-partitioning.ts';
import { nodeProbe } from '../schema/index.ts';
import { insertNodeIdentities, toNodeAnchors } from './node-identities.ts';
import { recordCollectorEvents } from './ops.ts';
import { ensurePartitions } from './partitions.ts';

// Row and operation types
//
export type NodeProbeInsert = typeof nodeProbe.$inferInsert;

// Primitive writes
//
export async function insertNodeProbe(db: Db, rows: NodeProbeInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(nodeProbe).values(rows).onConflictDoNothing();
}

// Write workflows and state transitions
//
/**
 * Persist one batch of probe sample rows. Anchors node identities, rejects observations targeting complete
 * hours behind the rollup frontier, ensures a partition per distinct writable hour, then inserts.
 * Rolled raw hours remain present only as immutable buffers until compaction drops them. Store-lifetime
 * confirmed partition names make repeated batches in the same hour skip catalog I/O. Stale drops are
 * recorded as `stale_observation` collector events directly
 * (not re-enqueued through the writer). Insert stays idempotent on (node_public_key, observed_at): a
 * same-ms collision keeps the first row. Empty batch returns early.
 */
export async function recordNodeProbes(
    db: Db,
    observations: readonly NodeProbeObservation[],
    opts: {
        readonly now: Date;
        readonly hotWindowMs: number;
        readonly confirmedPartitions?: Set<string> | undefined;
        readonly dirtyRollupHourVersions?: Map<number, number> | undefined;
    },
): Promise<void> {
    if (observations.length === 0) return;
    const lowerBound = probeWritableLowerBound(opts.now, opts.hotWindowMs);
    const admitted: NodeProbeObservation[] = [];
    const stale: NodeProbeObservation[] = [];
    for (const observation of observations) {
        // Admit at or after the boundary; anything older targets a complete hour that compaction may roll.
        if (observation.observedAt.getTime() < lowerBound.getTime()) {
            stale.push(observation);
        } else {
            admitted.push(observation);
        }
    }
    const confirmed = await db.transaction(async (tx) => {
        if (stale.length > 0) {
            await recordCollectorEvents(
                tx,
                stale.map((observation) => staleProbeEvent(observation, opts.now)),
            );
        }
        if (admitted.length === 0) return [];
        await insertNodeIdentities(
            tx,
            toNodeAnchors(admitted.map((o) => ({ nodePublicKey: o.nodePublicKey, observedAt: o.observedAt }))),
        );
        const newlyConfirmed = await ensureProbePartitions(
            tx,
            admitted.map((o) => o.observedAt),
            opts.confirmedPartitions,
        );
        await insertNodeProbe(tx, admitted.map(toNodeProbeRow));
        return newlyConfirmed;
    });
    for (const name of confirmed) {
        opts.confirmedPartitions?.add(name);
    }
    for (const observation of admitted) {
        const start = probePartitionStart(observation.observedAt).getTime();
        const version = opts.dirtyRollupHourVersions?.get(start) ?? 0;
        opts.dirtyRollupHourVersions?.set(start, version + 1);
    }
}

// Private DB helpers
//
/**
 * Create every hourly partition covering a probe batch before insert, deduped by hour. A batch can
 * straddle an hour boundary at the flush cadence, so more than one may be needed. A confirmed warm hour
 * needs neither a catalog probe nor DDL.
 */
async function ensureProbePartitions(
    db: Db,
    observedAts: readonly Date[],
    confirmedPartitions?: Set<string>,
): Promise<readonly string[]> {
    const starts = new Set<number>();
    for (const observedAt of observedAts) {
        starts.add(probePartitionStart(observedAt).getTime());
    }
    return ensurePartitions(db, starts, {
        name: (start) => probePartitionName(new Date(start)),
        ddl: (start) => probePartitionDdl(new Date(start)),
        confirmedNames: confirmedPartitions,
    });
}

// Private row builders and merge rules
//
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
