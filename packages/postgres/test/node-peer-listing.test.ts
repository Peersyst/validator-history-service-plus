import { createHash } from 'node:crypto';
import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import {
    nodePublicKeyToString,
    parseNodePublicKey,
    Result,
    type NodeObservation,
    type NodePeerListingSnapshot,
    type NodePublicKey,
} from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import { recordNodeObservations } from '../src/repositories/node-observations.ts';
import { node, nodePeerListing, nodePeerListingCurrent } from '../src/schema/index.ts';
import { describeDb, expectRejectsWithCode, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

function nodeKey(fillByte: number): NodePublicKey {
    const bytes = new Uint8Array(33).fill(fillByte);
    bytes[0] = 0x02;
    return parseTestNodeKey(bytes);
}

function numberedNodeKey(value: number): NodePublicKey {
    const bytes = Buffer.alloc(33);
    bytes[0] = 0x02;
    bytes.writeUInt32BE(value, 29);
    return parseTestNodeKey(bytes);
}

function parseTestNodeKey(bytes: Uint8Array): NodePublicKey {
    const parsed = parseNodePublicKey(Buffer.from(bytes).toString('base64'));
    if (Result.isError(parsed)) throw parsed.error;
    return parsed.value;
}

const SOURCE = nodeKey(0x11);
const OTHER_SOURCE = nodeKey(0x22);
const A = nodeKey(0x33);
const B = nodeKey(0x44);
const C = nodeKey(0x55);
const SOURCE_STRING = nodePublicKeyToString(SOURCE);
const OTHER_SOURCE_STRING = nodePublicKeyToString(OTHER_SOURCE);
const A_STRING = nodePublicKeyToString(A);
const B_STRING = nodePublicKeyToString(B);
const C_STRING = nodePublicKeyToString(C);
const at = (second: number): Date => new Date(`2026-05-01T00:00:0${second}.000Z`);

function snapshot(
    sourceNodePublicKey: NodePublicKey,
    listedNodePublicKeys: readonly NodePublicKey[],
    observedAt: Date,
): NodePeerListingSnapshot {
    return { sourceNodePublicKey, listedNodePublicKeys, observedAt };
}

function observation(over: Partial<NodeObservation> = {}): NodeObservation {
    return {
        nodePublicKey: SOURCE,
        observedAt: at(1),
        direct: true,
        serverState: 'full',
        version: '2.0.0',
        oldestLedger: 100,
        newestLedger: 200,
        ledgerRanges: 1,
        ledgerCount: 101,
        ...over,
    };
}

describeDb('node peer listing history', () => {
    let h: TestDb;

    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
    }, 120_000);

    afterAll(async () => {
        await h.stop();
    });

    it('opens, refreshes, closes, and reopens edges idempotently without regressing on stale or equal snapshots', async () => {
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [A, B], at(1))]);
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [A, B], at(2))]);
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [], at(1))]);
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [], at(2))]);
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [A, B], at(2))]);

        let rows = await h.db.select().from(nodePeerListing).orderBy(nodePeerListing.listedNodePublicKey);
        expect(rows).toHaveLength(2);
        expect(rows.every((row) => row.lastSeenAt.getTime() === at(2).getTime())).toBe(true);
        expect(rows.every((row) => row.supersededAt === null)).toBe(true);

        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [A], at(3))]);
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [], at(4))]);
        // Neither an older presence nor one exactly at the closure instant can reopen a closed epoch.
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [B], at(3))]);
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [A], at(4))]);
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [C], at(3))]);
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [B], at(5))]);
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [B], at(5))]);

        rows = await h.db
            .select()
            .from(nodePeerListing)
            .orderBy(nodePeerListing.listedNodePublicKey, nodePeerListing.epochStart);
        expect(rows).toEqual([
            expect.objectContaining({
                sourceNodePublicKey: SOURCE_STRING,
                listedNodePublicKey: A_STRING,
                epochStart: at(1),
                lastSeenAt: at(3),
                supersededAt: at(4),
            }),
            expect.objectContaining({
                sourceNodePublicKey: SOURCE_STRING,
                listedNodePublicKey: B_STRING,
                epochStart: at(1),
                lastSeenAt: at(2),
                supersededAt: at(3),
            }),
            expect.objectContaining({
                sourceNodePublicKey: SOURCE_STRING,
                listedNodePublicKey: B_STRING,
                epochStart: at(5),
                lastSeenAt: at(5),
                supersededAt: null,
            }),
        ]);
        expect(await h.db.select().from(nodePeerListingCurrent)).toEqual([
            {
                sourceNodePublicKey: SOURCE_STRING,
                listedNodePublicKey: B_STRING,
                epochStart: at(5),
                lastSeenAt: at(5),
            },
        ]);
    });

    it('reconciles each observed source independently and does not close a source missing from a crawl', async () => {
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, [A], at(1)), snapshot(OTHER_SOURCE, [A], at(1))]);
        // This crawl has an authoritative empty snapshot only for SOURCE. OTHER_SOURCE may have failed
        // or simply been unseen, so its edge must stay open.
        await recordNodeObservations(h.db, [observation({ observedAt: at(2) })], [], [snapshot(SOURCE, [], at(2))]);

        const current = await h.db.select().from(nodePeerListingCurrent);
        expect(current).toEqual([
            expect.objectContaining({ sourceNodePublicKey: OTHER_SOURCE_STRING, listedNodePublicKey: A_STRING }),
        ]);
    });

    it('folds interleaved source snapshots in time order before applying batched changes', async () => {
        await recordNodeObservations(
            h.db,
            [],
            [],
            [
                snapshot(SOURCE, [B], at(5)),
                snapshot(SOURCE, [A], at(1)),
                snapshot(OTHER_SOURCE, [C], at(2)),
                snapshot(SOURCE, [], at(4)),
                snapshot(SOURCE, [A, B], at(3)),
                snapshot(SOURCE, [C], at(4)),
            ],
        );

        const rows = await h.db
            .select()
            .from(nodePeerListing)
            .orderBy(
                nodePeerListing.sourceNodePublicKey,
                nodePeerListing.listedNodePublicKey,
                nodePeerListing.epochStart,
            );
        expect(rows).toHaveLength(4);
        expect(rows).toEqual(
            expect.arrayContaining([
                expect.objectContaining({
                    sourceNodePublicKey: OTHER_SOURCE_STRING,
                    listedNodePublicKey: C_STRING,
                    epochStart: at(2),
                    lastSeenAt: at(2),
                    supersededAt: null,
                }),
                expect.objectContaining({
                    sourceNodePublicKey: SOURCE_STRING,
                    listedNodePublicKey: A_STRING,
                    epochStart: at(1),
                    lastSeenAt: at(3),
                    supersededAt: at(4),
                }),
                expect.objectContaining({
                    sourceNodePublicKey: SOURCE_STRING,
                    listedNodePublicKey: B_STRING,
                    epochStart: at(3),
                    lastSeenAt: at(3),
                    supersededAt: at(4),
                }),
                expect.objectContaining({
                    sourceNodePublicKey: SOURCE_STRING,
                    listedNodePublicKey: B_STRING,
                    epochStart: at(5),
                    lastSeenAt: at(5),
                    supersededAt: null,
                }),
            ]),
        );
    });

    it('stores ML-DSA-44 topology without oversized indexes and preserves interval uniqueness', async () => {
        // High-entropy keys prevent TOAST compression from hiding an oversized compound index.
        const keys = [1, 2].map((seed) =>
            parseTestNodeKey(
                Buffer.concat(
                    Array.from({ length: 41 }, (_, index) => createHash('sha256').update(`${seed}:${index}`).digest()),
                ),
            ),
        );
        const source = keys[0];
        const target = keys[1];
        if (source === undefined || target === undefined) throw new Error('missing test keys');
        const snapshots = [snapshot(source, [target], at(1)), snapshot(target, [source], at(1))];
        await recordNodeObservations(h.db, [], [], snapshots);
        await recordNodeObservations(h.db, [], [], snapshots);
        expect(await h.db.select().from(nodePeerListingCurrent)).toHaveLength(2);
        await expectRejectsWithCode(
            h.db.insert(nodePeerListing).values({
                sourceNodePublicKey: nodePublicKeyToString(source),
                listedNodePublicKey: nodePublicKeyToString(target),
                epochStart: at(2),
                lastSeenAt: at(2),
            }),
            '23505',
        );
        await recordNodeObservations(h.db, [], [], [snapshot(source, [], at(2))]);
        await recordNodeObservations(h.db, [], [], [snapshot(source, [target], at(3))]);
        expect(await h.db.select().from(nodePeerListing)).toHaveLength(3);
        expect(await h.db.select().from(nodePeerListingCurrent)).toEqual(
            expect.arrayContaining([
                expect.objectContaining({
                    sourceNodePublicKey: nodePublicKeyToString(source),
                    listedNodePublicKey: nodePublicKeyToString(target),
                    epochStart: at(3),
                }),
            ]),
        );
    });

    it('inserts and refreshes a peer batch beyond the single-statement parameter limit', async () => {
        // Five bound columns per listing make row 13,108 exceed PostgreSQL's 65,535 parameter ceiling.
        const targets = Array.from({ length: 13_108 }, (_, index) => numberedNodeKey(index + 1));

        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, targets, at(1))]);
        await recordNodeObservations(h.db, [], [], [snapshot(SOURCE, targets, at(2))]);

        const result = await h.db.execute(sql`
            select
                count(*)::int as total,
                count(*) filter (where last_seen_at = ${at(2)})::int as refreshed
            from public.node_peer_listing
        `);
        expect(result.rows).toEqual([{ total: targets.length, refreshed: targets.length }]);
    }, 180_000);

    it('rolls back topology and newly anchored identities when a later coverage write fails', async () => {
        await expectRejectsWithCode(
            recordNodeObservations(h.db, [observation({ ledgerCount: 1e19 })], [], [snapshot(SOURCE, [A], at(1))]),
            '22003',
        );

        expect(await h.db.select().from(nodePeerListing)).toEqual([]);
        expect(await h.db.select().from(node)).toEqual([]);
    });

    it('enforces identity, one-open-edge, distinct-node, and interval-order constraints', async () => {
        const firstSeen = at(1);
        await h.db.insert(node).values([
            { publicKey: SOURCE_STRING, firstSeen },
            { publicKey: A_STRING, firstSeen },
        ]);
        const base = {
            sourceNodePublicKey: SOURCE_STRING,
            listedNodePublicKey: A_STRING,
            epochStart: at(1),
            lastSeenAt: at(1),
        };

        await expectRejectsWithCode(
            h.db.insert(nodePeerListing).values({ ...base, listedNodePublicKey: 'UNKNOWN' }),
            '23503',
        );
        await expectRejectsWithCode(
            h.db.insert(nodePeerListing).values({ ...base, listedNodePublicKey: SOURCE_STRING }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(nodePeerListing).values({ ...base, epochStart: at(2), lastSeenAt: at(1) }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(nodePeerListing).values({ ...base, lastSeenAt: at(2), supersededAt: at(1) }),
            '23514',
        );
        await h.db.insert(nodePeerListing).values(base);
        await expectRejectsWithCode(
            h.db.insert(nodePeerListing).values({ ...base, epochStart: at(2), lastSeenAt: at(2) }),
            '23505',
        );
    });
});
