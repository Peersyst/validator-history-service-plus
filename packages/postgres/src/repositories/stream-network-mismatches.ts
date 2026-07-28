import { decideStreamNetworkMismatchEpisodeMerge, type StreamNetworkMismatchObservation } from '@vhs-plus/domain';
import { and, eq, inArray, or, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { streamNetworkMismatch } from '../schema/index.ts';

// Row and operation types
//
type StreamNetworkMismatchRow = typeof streamNetworkMismatch.$inferSelect;
type StreamNetworkMismatchInsert = typeof streamNetworkMismatch.$inferInsert;

type MutableEpisode = Omit<StreamNetworkMismatchInsert, 'id'> & {
    existingIds: number[];
};

type ObservationGroup = [StreamNetworkMismatchObservation, ...StreamNetworkMismatchObservation[]];

interface MismatchIdentity {
    readonly nodePublicKey: string;
    readonly endpointUrl: string;
    readonly expectedNetworkId: number;
    readonly actualNetworkId: number;
}

// Persistence projections
//
function toEpisodeRow(observation: StreamNetworkMismatchObservation): MutableEpisode {
    return {
        existingIds: [],
        nodePublicKey: observation.nodePublicKey,
        endpointUrl: observation.endpointUrl,
        expectedNetworkId: observation.expectedNetworkId,
        actualNetworkId: observation.actualNetworkId,
        firstObservedAt: observation.observedAt,
        lastObservedAt: observation.observedAt,
        recentUntil: observation.recentUntil,
    };
}

function toPersistedEpisode(row: StreamNetworkMismatchRow): MutableEpisode {
    const { id, ...episode } = row;
    return { ...episode, existingIds: [id] };
}

// Write workflows and state transitions
//
/**
 * Fold retry observations into bounded mismatch episodes. A transaction-scoped advisory lock per
 * complete mismatch identity serializes both the no-row insert case and existing-row extension across
 * observer processes. Folding treats each persisted episode and incoming observation as an interval,
 * then unions every overlap so reverse-order replay and bridging evidence remain commutative.
 */
export async function recordStreamNetworkMismatchObservations(
    db: Db,
    observations: readonly StreamNetworkMismatchObservation[],
): Promise<void> {
    if (observations.length === 0) return;

    const observationsByIdentity = groupObservations(observations);
    const identities = [...observationsByIdentity.values()]
        .map(([first]) => toIdentity(first))
        .sort((left, right) => identityKey(left).localeCompare(identityKey(right)));

    await db.transaction(async (tx) => {
        for (const identity of identities) {
            await lockIdentity(tx, identityKey(identity));
        }
        const persisted = await loadEpisodes(tx, identities);
        const persistedByIdentity = new Map<string, MutableEpisode[]>();
        for (const row of persisted) {
            episodesFor(persistedByIdentity, identityKey(row)).push(toPersistedEpisode(row));
        }

        for (const identity of identities) {
            const key = identityKey(identity);
            const incoming = observationsByIdentity.get(key) ?? [];
            const merged = mergeEpisodes([...episodesFor(persistedByIdentity, key), ...incoming.map(toEpisodeRow)]);
            await applyMergedEpisodes(tx, merged);
        }
    });
}

// Private DB helpers
//
async function lockIdentity(db: Db, key: string): Promise<void> {
    await db.execute(sql`select pg_advisory_xact_lock(hashtextextended(${key}, 0))`);
}

async function loadEpisodes(db: Db, identities: readonly MismatchIdentity[]): Promise<StreamNetworkMismatchRow[]> {
    const predicates = identities.map((identity) =>
        and(
            eq(streamNetworkMismatch.nodePublicKey, identity.nodePublicKey),
            eq(streamNetworkMismatch.endpointUrl, identity.endpointUrl),
            eq(streamNetworkMismatch.expectedNetworkId, identity.expectedNetworkId),
            eq(streamNetworkMismatch.actualNetworkId, identity.actualNetworkId),
        ),
    );
    const where = or(...predicates);
    if (where === undefined) return [];
    return db.select().from(streamNetworkMismatch).where(where).for('update');
}

async function applyMergedEpisodes(db: Db, episodes: readonly MutableEpisode[]): Promise<void> {
    const removedIds = episodes.flatMap((episode) => episode.existingIds.slice(1));
    if (removedIds.length > 0) {
        await db.delete(streamNetworkMismatch).where(inArray(streamNetworkMismatch.id, removedIds));
    }

    for (const episode of episodes) {
        const keeperId = episode.existingIds[0];
        if (keeperId === undefined) continue;
        await db
            .update(streamNetworkMismatch)
            .set({
                firstObservedAt: sql`least(${streamNetworkMismatch.firstObservedAt}, ${episode.firstObservedAt})`,
                lastObservedAt: sql`greatest(${streamNetworkMismatch.lastObservedAt}, ${episode.lastObservedAt})`,
                recentUntil: sql`greatest(${streamNetworkMismatch.recentUntil}, ${episode.recentUntil})`,
            })
            .where(eq(streamNetworkMismatch.id, keeperId));
    }

    const inserted = episodes.filter((episode) => episode.existingIds.length === 0);
    if (inserted.length === 0) return;
    await db
        .insert(streamNetworkMismatch)
        .values(
            inserted.map((row) => ({
                nodePublicKey: row.nodePublicKey,
                endpointUrl: row.endpointUrl,
                expectedNetworkId: row.expectedNetworkId,
                actualNetworkId: row.actualNetworkId,
                firstObservedAt: row.firstObservedAt,
                lastObservedAt: row.lastObservedAt,
                recentUntil: row.recentUntil,
            })),
        )
        .onConflictDoNothing();
}

// Private row builders and merge rules
//
function groupObservations(observations: readonly StreamNetworkMismatchObservation[]): Map<string, ObservationGroup> {
    const grouped = new Map<string, ObservationGroup>();
    for (const observation of observations) {
        const key = identityKey(observation);
        const group = grouped.get(key);
        if (group === undefined) {
            grouped.set(key, [observation]);
        } else {
            group.push(observation);
        }
    }
    return grouped;
}

function mergeEpisodes(rows: readonly MutableEpisode[]): MutableEpisode[] {
    const ordered = [...rows].sort(
        (left, right) =>
            left.firstObservedAt.getTime() - right.firstObservedAt.getTime() ||
            left.recentUntil.getTime() - right.recentUntil.getTime(),
    );
    const merged: MutableEpisode[] = [];
    for (const row of ordered) {
        const previous = merged.at(-1);
        if (previous === undefined) {
            merged.push({ ...row, existingIds: [...row.existingIds] });
            continue;
        }
        const decision = decideStreamNetworkMismatchEpisodeMerge(previous, row);
        if (decision.kind === 'separate') {
            merged.push({ ...row, existingIds: [...row.existingIds] });
            continue;
        }
        previous.firstObservedAt = decision.episode.firstObservedAt;
        previous.lastObservedAt = decision.episode.lastObservedAt;
        previous.recentUntil = decision.episode.recentUntil;
        previous.existingIds.push(...row.existingIds);
    }
    return merged;
}

function toIdentity(observation: StreamNetworkMismatchObservation): MismatchIdentity {
    return {
        nodePublicKey: observation.nodePublicKey,
        endpointUrl: observation.endpointUrl,
        expectedNetworkId: observation.expectedNetworkId,
        actualNetworkId: observation.actualNetworkId,
    };
}

function episodesFor(episodes: Map<string, MutableEpisode[]>, key: string): MutableEpisode[] {
    const existing = episodes.get(key);
    if (existing !== undefined) return existing;
    const created: MutableEpisode[] = [];
    episodes.set(key, created);
    return created;
}

function identityKey(identity: MismatchIdentity): string {
    return JSON.stringify([
        identity.nodePublicKey,
        identity.endpointUrl,
        identity.expectedNetworkId,
        identity.actualNetworkId,
    ]);
}
