import {
    decideStreamNetworkMismatchEpisodeMerge,
    type StreamNetworkMismatchEpisodeWindow,
    type StreamNetworkMismatchObservation,
} from '@vhs-plus/domain';
import { and, eq, or, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { streamNetworkMismatch } from '../schema/index.ts';

// Row and operation types
//
type StreamNetworkMismatchRow = typeof streamNetworkMismatch.$inferSelect;
type StreamNetworkMismatchInsert = typeof streamNetworkMismatch.$inferInsert;

type MutableEpisode = Omit<StreamNetworkMismatchInsert, 'id'> & {
    existingIds: number[];
    /**
     * The window this episode carried when it was loaded, or `null` for a row built from an incoming
     * observation. Keeper updates diff against it so history the batch never touched is not rewritten.
     */
    readonly loaded: StreamNetworkMismatchEpisodeWindow | null;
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
        loaded: null,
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
    return { ...episode, existingIds: [id], loaded: episode };
}

// Write workflows and state transitions
//
/**
 * Fold retry observations into bounded mismatch episodes. A transaction-scoped advisory lock per
 * complete mismatch identity serializes both the no-row insert case and existing-row extension across
 * observer processes. Folding treats each persisted episode and incoming observation as an interval,
 * then unions every overlap so reverse-order replay and bridging evidence remain commutative.
 *
 * Every identity in the batch is merged in memory before anything is written, so the transaction
 * costs a fixed number of statements (lock, load, delete, update, insert) no matter how many
 * identities the batch carries.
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
        await lockIdentities(tx, identities);
        const persisted = await loadEpisodes(tx, identities);
        const persistedByIdentity = new Map<string, MutableEpisode[]>();
        for (const row of persisted) {
            episodesFor(persistedByIdentity, identityKey(row)).push(toPersistedEpisode(row));
        }

        const merged = identities.flatMap((identity) => {
            const key = identityKey(identity);
            const incoming = observationsByIdentity.get(key) ?? [];
            return mergeEpisodes([...episodesFor(persistedByIdentity, key), ...incoming.map(toEpisodeRow)]);
        });
        await applyMergedEpisodes(tx, merged);
    });
}

// Private DB helpers
//
/**
 * Take every identity lock in one statement. The keys arrive already sorted, and the lock function is
 * applied over the array in that order, so two observers with overlapping batches still acquire the
 * shared identities in the same sequence and cannot deadlock against each other.
 */
async function lockIdentities(db: Db, identities: readonly MismatchIdentity[]): Promise<void> {
    if (identities.length === 0) return;
    const lockKeys = sql.join(
        identities.map((identity) => sql`${identityKey(identity)}::text`),
        sql`, `,
    );
    await db.execute(sql`
        select pg_advisory_xact_lock(hashtextextended(lock_key.key, 0))
        from unnest(array[${lockKeys}]) with ordinality as lock_key(key, lock_order)
        order by lock_key.lock_order
    `);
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

/**
 * Write the merged batch of every identity through one delete, one update, and one insert. The order
 * matters: a fresh episode inserted before a keeper update lands can carry the `first_observed_at`
 * that update is about to move onto the keeper, which collides on the episode identity index.
 */
async function applyMergedEpisodes(db: Db, episodes: readonly MutableEpisode[]): Promise<void> {
    const removedIds = episodes.flatMap((episode) => episode.existingIds.slice(1));
    if (removedIds.length > 0) {
        // One array bind instead of one bind per id: a batch that bridges long-retained history can
        // absorb more rows than the 65535 parameters a single statement is allowed to carry.
        await db
            .delete(streamNetworkMismatch)
            .where(sql`${streamNetworkMismatch.id} = any(${sql.param(removedIds)}::bigint[])`);
    }

    await extendKeepers(db, episodes);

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

/**
 * Extend every surviving episode whose window actually moved, in one set-based update joined against
 * the merged windows. Two properties matter here.
 *
 * Keepers whose merged window equals the loaded one are left out: a no-op update still writes a new
 * row version, so a recurring identity would rewrite its entire retained history on every flush.
 *
 * The windows arrive as four parallel arrays rather than a `values` tuple list, so the statement
 * always binds exactly four parameters no matter how many keepers it carries and cannot cross the
 * 65535 parameters a Bind message can address. Timestamps travel as ISO text and the array casts stay
 * explicit, otherwise Postgres infers `text` for each unnested column.
 *
 * The `least`/`greatest` pairs stay even though `for update` already froze these rows: they keep the
 * write commutative, so a replayed or older batch can never shrink a persisted window.
 */
async function extendKeepers(db: Db, episodes: readonly MutableEpisode[]): Promise<void> {
    const ids: number[] = [];
    const firstObservedAt: string[] = [];
    const lastObservedAt: string[] = [];
    const recentUntil: string[] = [];
    for (const episode of episodes) {
        const keeperId = episode.existingIds[0];
        if (keeperId === undefined || !keeperWindowMoved(episode)) continue;
        ids.push(keeperId);
        firstObservedAt.push(episode.firstObservedAt.toISOString());
        lastObservedAt.push(episode.lastObservedAt.toISOString());
        recentUntil.push(episode.recentUntil.toISOString());
    }
    if (ids.length === 0) return;
    await db.execute(sql`
        update public.stream_network_mismatch as episode
        set first_observed_at = least(episode.first_observed_at, keeper.first_observed_at),
            last_observed_at = greatest(episode.last_observed_at, keeper.last_observed_at),
            recent_until = greatest(episode.recent_until, keeper.recent_until)
        from unnest(
            ${sql.param(ids)}::bigint[],
            ${sql.param(firstObservedAt)}::timestamptz[],
            ${sql.param(lastObservedAt)}::timestamptz[],
            ${sql.param(recentUntil)}::timestamptz[]
        ) as keeper(id, first_observed_at, last_observed_at, recent_until)
        where episode.id = keeper.id
    `);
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

/**
 * Whether a keeper's merged window provably differs from the window it was loaded with. A keeper id
 * absorbed into a row built from an incoming observation carries no loaded window, so it cannot be
 * proven unchanged and is written.
 */
function keeperWindowMoved(episode: MutableEpisode): boolean {
    const loaded = episode.loaded;
    if (loaded === null) return true;
    return (
        loaded.firstObservedAt.getTime() !== episode.firstObservedAt.getTime() ||
        loaded.lastObservedAt.getTime() !== episode.lastObservedAt.getTime() ||
        loaded.recentUntil.getTime() !== episode.recentUntil.getTime()
    );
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
