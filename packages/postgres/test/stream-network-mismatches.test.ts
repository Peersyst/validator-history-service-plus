import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import {
    parseNodePublicKey,
    Result,
    type NodePublicKey,
    type StreamNetworkMismatchObservation,
} from '@vhs-plus/domain';
import { asc, eq, sql } from 'drizzle-orm';
import { recordStreamNetworkMismatchObservations } from '../src/repositories/stream-network-mismatches.ts';
import { node, streamNetworkMismatch, streamNetworkMismatchStatus } from '../src/schema/index.ts';
import { describeDb, expectRejectsWithCode, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

function nodeKey(): NodePublicKey {
    return keyFromByte(2);
}

/** A canonical node key that is never inserted into `node`, so writes referencing it violate the FK. */
function unregisteredNodeKey(): NodePublicKey {
    return keyFromByte(3);
}

// Canonical key parsing is memoized: the bind-ceiling case builds tens of thousands of rows from one
// key, and re-decoding per row costs more than every database round trip in this suite combined.
const keysByByte = new Map<number, NodePublicKey>();

function keyFromByte(byte: number): NodePublicKey {
    const cached = keysByByte.get(byte);
    if (cached !== undefined) return cached;
    const parsed = parseNodePublicKey(Buffer.alloc(33, byte).toString('base64'));
    if (Result.isError(parsed)) throw parsed.error;
    keysByByte.set(byte, parsed.value);
    return parsed.value;
}

function episodeTime(minutes: number): Date {
    return new Date(Date.parse('2026-07-28T00:00:00.000Z') + minutes * 60_000);
}

function observation(
    observedAt: Date,
    recentUntil: Date,
    overrides: Partial<StreamNetworkMismatchObservation> = {},
): StreamNetworkMismatchObservation {
    return {
        nodePublicKey: nodeKey(),
        endpointUrl: 'ws://203.0.113.7:6006',
        expectedNetworkId: 0,
        actualNetworkId: 1,
        observedAt,
        recentUntil,
        ...overrides,
    };
}

function episodeRow(
    endpointUrl: string,
    firstObservedAt: Date,
    recentUntil: Date,
): typeof streamNetworkMismatch.$inferInsert {
    return {
        nodePublicKey: nodeKey(),
        endpointUrl,
        expectedNetworkId: 0,
        actualNetworkId: 1,
        firstObservedAt,
        lastObservedAt: firstObservedAt,
        recentUntil,
    };
}

/**
 * Row versions keyed by episode id. PostgreSQL stamps a new `xmin` on every UPDATE, including one
 * that writes the values a row already holds, so this is what proves an untouched row was skipped.
 */
async function rowVersions(db: TestDb['db']): Promise<Map<number, string>> {
    const rows = await db
        .select({ id: streamNetworkMismatch.id, rowVersion: sql<string>`xmin::text` })
        .from(streamNetworkMismatch);
    return new Map(rows.map((row) => [row.id, row.rowVersion]));
}

describeDb('stream network mismatch episodes', () => {
    let h: TestDb;

    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
    });

    afterAll(async () => {
        await h.stop();
    });

    it('extends one recent episode idempotently and starts another after the visibility gap', async () => {
        const first = new Date('2026-07-28T00:00:00.000Z');
        const second = new Date('2026-07-28T00:30:00.000Z');
        const recurrence = new Date('2026-07-28T02:00:00.000Z');
        await h.db.insert(node).values({ publicKey: nodeKey(), firstSeen: first });

        await recordStreamNetworkMismatchObservations(h.db, [
            observation(second, new Date('2026-07-28T01:31:00.000Z')),
            observation(first, new Date('2026-07-28T01:01:00.000Z')),
            observation(first, new Date('2026-07-28T01:01:00.000Z')),
        ]);
        await recordStreamNetworkMismatchObservations(h.db, [
            observation(second, new Date('2026-07-28T01:31:00.000Z')),
        ]);

        expect(await h.db.select().from(streamNetworkMismatch)).toMatchObject([
            {
                firstObservedAt: first,
                lastObservedAt: second,
                recentUntil: new Date('2026-07-28T01:31:00.000Z'),
            },
        ]);

        await recordStreamNetworkMismatchObservations(h.db, [
            observation(recurrence, new Date('2026-07-28T03:01:00.000Z')),
        ]);
        const episodes = await h.db
            .select()
            .from(streamNetworkMismatch)
            .orderBy(asc(streamNetworkMismatch.firstObservedAt));
        expect(episodes).toHaveLength(2);
        expect(episodes.map((episode) => episode.firstObservedAt)).toEqual([first, recurrence]);
    });

    it('merges reverse-order and bridging observations across separate persistence calls', async () => {
        await h.db.insert(node).values({ publicKey: nodeKey(), firstSeen: episodeTime(0) });

        await recordStreamNetworkMismatchObservations(h.db, [observation(episodeTime(30), episodeTime(91))]);
        await recordStreamNetworkMismatchObservations(h.db, [observation(episodeTime(0), episodeTime(61))]);
        expect(await h.db.select().from(streamNetworkMismatch)).toMatchObject([
            { firstObservedAt: episodeTime(0), lastObservedAt: episodeTime(30), recentUntil: episodeTime(91) },
        ]);

        await truncateAll(h.db);
        await h.db.insert(node).values({ publicKey: nodeKey(), firstSeen: episodeTime(0) });
        await recordStreamNetworkMismatchObservations(h.db, [observation(episodeTime(0), episodeTime(60))]);
        await recordStreamNetworkMismatchObservations(h.db, [observation(episodeTime(120), episodeTime(180))]);
        expect(await h.db.select().from(streamNetworkMismatch)).toHaveLength(2);

        await recordStreamNetworkMismatchObservations(h.db, [observation(episodeTime(30), episodeTime(150))]);
        expect(await h.db.select().from(streamNetworkMismatch)).toMatchObject([
            { firstObservedAt: episodeTime(0), lastObservedAt: episodeTime(120), recentUntil: episodeTime(180) },
        ]);
    });

    it('serializes concurrent inserts and preserves the greatest concurrent extension', async () => {
        await h.db.insert(node).values({ publicKey: nodeKey(), firstSeen: episodeTime(0) });

        await Promise.all([
            recordStreamNetworkMismatchObservations(h.db, [observation(episodeTime(0), episodeTime(61))]),
            recordStreamNetworkMismatchObservations(h.db, [observation(episodeTime(30), episodeTime(91))]),
        ]);
        await Promise.all([
            recordStreamNetworkMismatchObservations(h.db, [observation(episodeTime(45), episodeTime(106))]),
            recordStreamNetworkMismatchObservations(h.db, [observation(episodeTime(40), episodeTime(101))]),
        ]);

        expect(await h.db.select().from(streamNetworkMismatch)).toMatchObject([
            { firstObservedAt: episodeTime(0), lastObservedAt: episodeTime(45), recentUntil: episodeTime(106) },
        ]);
    });

    it('keeps endpoint and network claims as separate episode identities', async () => {
        const observedAt = new Date('2026-07-28T00:00:00.000Z');
        const recentUntil = new Date('2026-07-28T01:01:00.000Z');
        await h.db.insert(node).values({ publicKey: nodeKey(), firstSeen: observedAt });

        await recordStreamNetworkMismatchObservations(h.db, [
            observation(observedAt, recentUntil),
            observation(observedAt, recentUntil, { endpointUrl: 'ws://203.0.113.8:6006' }),
            observation(observedAt, recentUntil, { actualNetworkId: 2 }),
        ]);

        expect(await h.db.select().from(streamNetworkMismatch)).toHaveLength(3);
    });

    it('enforces safe network ids and ordered episode timestamps', async () => {
        const observedAt = new Date('2026-07-28T00:00:00.000Z');
        await h.db.insert(node).values({ publicKey: nodeKey(), firstSeen: observedAt });
        const base = {
            nodePublicKey: nodeKey(),
            endpointUrl: 'ws://203.0.113.7:6006',
            expectedNetworkId: 0,
            actualNetworkId: 1,
            firstObservedAt: observedAt,
            lastObservedAt: observedAt,
            recentUntil: new Date('2026-07-28T01:00:00.000Z'),
        };

        await h.db.insert(streamNetworkMismatch).values([
            { ...base, expectedNetworkId: 4294967295, actualNetworkId: 1 },
            { ...base, expectedNetworkId: 0, actualNetworkId: 4294967295 },
        ]);
        await expectRejectsWithCode(
            h.db.insert(streamNetworkMismatch).values({ ...base, expectedNetworkId: 4294967296 }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(streamNetworkMismatch).values({ ...base, actualNetworkId: 4294967296 }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(streamNetworkMismatch).values({ ...base, actualNetworkId: -1 }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(streamNetworkMismatch).values({ ...base, actualNetworkId: 0 }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(streamNetworkMismatch).values({
                ...base,
                recentUntil: new Date('2026-07-27T23:00:00.000Z'),
            }),
            '23514',
        );
    });

    it('derives recent and stale status from the PostgreSQL clock', async () => {
        const now = Date.now();
        await h.db.insert(node).values({ publicKey: nodeKey(), firstSeen: new Date(now - 120_000) });
        await recordStreamNetworkMismatchObservations(h.db, [
            observation(new Date(now - 120_000), new Date(now - 60_000)),
            observation(new Date(now), new Date(now + 60_000), { endpointUrl: 'ws://203.0.113.8:6006' }),
        ]);

        const statuses = await h.db
            .select()
            .from(streamNetworkMismatchStatus)
            .orderBy(asc(streamNetworkMismatchStatus.endpointUrl));
        expect(statuses.map(({ status }) => status)).toEqual(['stale', 'recent']);
    });

    it('extends, bridges, inserts, and restarts distinct identities in one batched call', async () => {
        const extended = 'ws://203.0.113.7:6006';
        const bridged = 'ws://203.0.113.8:6006';
        const restarted = 'ws://203.0.113.9:6006';
        await h.db.insert(node).values({ publicKey: nodeKey(), firstSeen: episodeTime(0) });
        const seeded = await h.db
            .insert(streamNetworkMismatch)
            .values([
                episodeRow(extended, episodeTime(0), episodeTime(60)),
                episodeRow(bridged, episodeTime(0), episodeTime(60)),
                episodeRow(bridged, episodeTime(120), episodeTime(180)),
                episodeRow(restarted, episodeTime(0), episodeTime(60)),
            ])
            .returning();
        const extendedId = firstRow(seeded.filter((row) => row.endpointUrl === extended)).id;
        const bridgedKeeperId = firstRow(
            seeded
                .filter((row) => row.endpointUrl === bridged)
                .sort((left, right) => left.firstObservedAt.getTime() - right.firstObservedAt.getTime()),
        ).id;

        await recordStreamNetworkMismatchObservations(h.db, [
            observation(episodeTime(30), episodeTime(90)),
            observation(episodeTime(30), episodeTime(150), { endpointUrl: bridged }),
            observation(episodeTime(200), episodeTime(260), { actualNetworkId: 2 }),
            observation(episodeTime(90), episodeTime(150), { endpointUrl: restarted }),
        ]);

        const rows = await h.db
            .select()
            .from(streamNetworkMismatch)
            .orderBy(asc(streamNetworkMismatch.firstObservedAt));
        const identityRows = (endpointUrl: string, actualNetworkId: number) =>
            rows.filter((row) => row.endpointUrl === endpointUrl && row.actualNetworkId === actualNetworkId);

        expect(rows).toHaveLength(5);
        expect(identityRows(extended, 1)).toMatchObject([
            {
                id: extendedId,
                firstObservedAt: episodeTime(0),
                lastObservedAt: episodeTime(30),
                recentUntil: episodeTime(90),
            },
        ]);
        expect(identityRows(bridged, 1)).toMatchObject([
            {
                id: bridgedKeeperId,
                firstObservedAt: episodeTime(0),
                lastObservedAt: episodeTime(120),
                recentUntil: episodeTime(180),
            },
        ]);
        expect(identityRows(extended, 2)).toMatchObject([
            { firstObservedAt: episodeTime(200), lastObservedAt: episodeTime(200), recentUntil: episodeTime(260) },
        ]);
        expect(identityRows(restarted, 1)).toMatchObject([
            { firstObservedAt: episodeTime(0), lastObservedAt: episodeTime(0), recentUntil: episodeTime(60) },
            { firstObservedAt: episodeTime(90), lastObservedAt: episodeTime(90), recentUntil: episodeTime(150) },
        ]);
    });

    it('rolls the whole batch back when one identity in it violates the node foreign key', async () => {
        const bridged = 'ws://203.0.113.8:6006';
        await h.db.insert(node).values({ publicKey: nodeKey(), firstSeen: episodeTime(0) });
        const seeded = await h.db
            .insert(streamNetworkMismatch)
            .values([
                episodeRow(bridged, episodeTime(0), episodeTime(60)),
                episodeRow(bridged, episodeTime(120), episodeTime(180)),
            ])
            .returning();

        // The unregistered node reaches the batched insert, which runs after the bridge already
        // deleted its absorbed row and moved the keeper window, so only a real rollback restores both.
        await expectRejectsWithCode(
            recordStreamNetworkMismatchObservations(h.db, [
                observation(episodeTime(30), episodeTime(150), { endpointUrl: bridged }),
                observation(episodeTime(0), episodeTime(60), { nodePublicKey: unregisteredNodeKey() }),
            ]),
            '23503',
        );

        expect(
            await h.db.select().from(streamNetworkMismatch).orderBy(asc(streamNetworkMismatch.firstObservedAt)),
        ).toEqual(seeded);
    });

    it('extends one episode of an identity whose retained history exceeds the bind-parameter cap', async () => {
        // One window per keeper carries four binds, so this history alone would need 65,536 of the
        // 65,535 parameters a single statement can address if every keeper were written.
        const episodes = 16_384;
        const lastEpisodeMinute = (episodes - 1) * 10;
        await h.db.insert(node).values({ publicKey: nodeKey(), firstSeen: episodeTime(0) });
        const seeded = Array.from({ length: episodes }, (_, index) =>
            episodeRow('ws://203.0.113.7:6006', episodeTime(index * 10), episodeTime(index * 10 + 5)),
        );
        // The seeding itself is chunked: seven columns per row hit the same cap in one insert.
        for (let start = 0; start < seeded.length; start += 1_000) {
            await h.db.insert(streamNetworkMismatch).values(seeded.slice(start, start + 1_000));
        }

        await recordStreamNetworkMismatchObservations(h.db, [
            observation(episodeTime(lastEpisodeMinute + 3), episodeTime(lastEpisodeMinute + 8)),
        ]);

        const total = await h.db.execute(sql`select count(*)::int as count from stream_network_mismatch`);
        expect(total.rows).toEqual([{ count: episodes }]);
        const extended = await h.db
            .select()
            .from(streamNetworkMismatch)
            .where(eq(streamNetworkMismatch.firstObservedAt, episodeTime(lastEpisodeMinute)));
        expect(extended).toMatchObject([
            {
                lastObservedAt: episodeTime(lastEpisodeMinute + 3),
                recentUntil: episodeTime(lastEpisodeMinute + 8),
            },
        ]);
        const untouched = await h.db
            .select()
            .from(streamNetworkMismatch)
            .where(eq(streamNetworkMismatch.firstObservedAt, episodeTime(0)));
        expect(untouched).toMatchObject([{ lastObservedAt: episodeTime(0), recentUntil: episodeTime(5) }]);
    }, 120_000);

    it('leaves the row version of an episode the batch never touched untouched', async () => {
        const endpointUrl = 'ws://203.0.113.7:6006';
        await h.db.insert(node).values({ publicKey: nodeKey(), firstSeen: episodeTime(0) });
        const seeded = await h.db
            .insert(streamNetworkMismatch)
            .values([
                episodeRow(endpointUrl, episodeTime(0), episodeTime(60)),
                episodeRow(endpointUrl, episodeTime(120), episodeTime(180)),
            ])
            .returning();
        const extendedId = firstRow(
            seeded.filter((row) => row.firstObservedAt.getTime() === episodeTime(0).getTime()),
        ).id;
        const untouchedId = firstRow(
            seeded.filter((row) => row.firstObservedAt.getTime() === episodeTime(120).getTime()),
        ).id;
        const before = await rowVersions(h.db);

        await recordStreamNetworkMismatchObservations(h.db, [observation(episodeTime(30), episodeTime(90))]);

        const after = await rowVersions(h.db);
        expect(
            await h.db.select().from(streamNetworkMismatch).where(eq(streamNetworkMismatch.id, extendedId)),
        ).toMatchObject([{ lastObservedAt: episodeTime(30), recentUntil: episodeTime(90) }]);
        expect(after.get(extendedId)).not.toBe(before.get(extendedId));
        expect(after.get(untouchedId)).toBe(before.get(untouchedId));
    });
});
