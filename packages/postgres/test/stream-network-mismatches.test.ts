import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import {
    parseNodePublicKey,
    Result,
    type NodePublicKey,
    type StreamNetworkMismatchObservation,
} from '@vhs-plus/domain';
import { asc } from 'drizzle-orm';
import { recordStreamNetworkMismatchObservations } from '../src/repositories/stream-network-mismatches.ts';
import { node, streamNetworkMismatch, streamNetworkMismatchStatus } from '../src/schema/index.ts';
import { describeDb, expectRejectsWithCode, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

function nodeKey(): NodePublicKey {
    const parsed = parseNodePublicKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));
    if (Result.isError(parsed)) throw parsed.error;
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
});
