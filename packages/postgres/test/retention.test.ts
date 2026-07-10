import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import { pruneExpired, retentionPolicies } from '../src/repositories/retention.ts';
import type { Db } from '../src/db.ts';
import {
    collectorEvent,
    crawlRun,
    ledger,
    node,
    nodeConnectionSession,
    nodeCoverage,
    nodePeerListing,
    nodeState,
    observerStatus,
    validationRollupDaily,
    validationRollupHourly,
    validator,
} from '../src/schema/index.ts';
import { describeDb, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

const DAY = 86_400_000;

// The 14 non-negative validation-rollup counts are all irrelevant to retention, which keys only on the
// time bucket, so zero them and vary only the bucket column.
function validationRollupRow(masterKey: string, time: Date, grain: 'hour' | 'day') {
    const base = {
        validatorMasterKey: masterKey,
        opportunityCount: 0,
        signedInWindow: 0,
        lateFullOnly: 0,
        partialOnly: 0,
        canonicalFullObserved: 0,
        canonicalPartialOnlyObserved: 0,
        divergent: 0,
        arrLt500ms: 0,
        arrLt1s: 0,
        arrLt2s: 0,
        arrLt4s: 0,
        arrLt8s: 0,
        arrLt30s: 0,
        arrGte30s: 0,
    };
    return grain === 'day' ? { ...base, dayStart: time } : { ...base, hourStart: time };
}

describeDb('time-based row retention', () => {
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

    async function seedLedger(db: Db, ledgerIndex: number, closeTime: Date): Promise<void> {
        const ledgerHash = ledgerIndex.toString(16).toUpperCase().padStart(64, '0');
        await db.insert(ledger).values({ ledgerIndex, closeTime, ledgerHash, txnCount: 0 });
    }

    it('deletes rows older than the window, keeps recent rows, and keeps the daily rollup forever at 0', async () => {
        const db = h.db;
        const old = new Date(Date.now() - 100 * DAY);
        const recent = new Date(Date.now() - 1 * DAY);

        await db.insert(validator).values({ masterKey: 'VAL_A', firstSeen: old }).onConflictDoNothing();
        await db.insert(node).values({ publicKey: 'NODE_A', firstSeen: old }).onConflictDoNothing();
        await seedLedger(db, 1, old);
        await seedLedger(db, 2, recent);
        await db.insert(collectorEvent).values([
            { observedAt: old, kind: 'test' },
            { observedAt: recent, kind: 'test' },
        ]);
        // node_state is the one changelog in the retention set: a state flip past the window is pruned.
        await db.insert(nodeState).values([
            { nodePublicKey: 'NODE_A', changedAt: old, serverState: 'full' },
            { nodePublicKey: 'NODE_A', changedAt: recent, serverState: 'connected' },
        ]);
        await db.insert(observerStatus).values([{ observedAt: old }, { observedAt: recent }]);
        await db
            .insert(validationRollupHourly)
            .values([
                validationRollupRow('VAL_A', old, 'hour') as typeof validationRollupHourly.$inferInsert,
                validationRollupRow('VAL_A', recent, 'hour') as typeof validationRollupHourly.$inferInsert,
            ]);
        await db
            .insert(validationRollupDaily)
            .values([
                validationRollupRow('VAL_A', old, 'day') as typeof validationRollupDaily.$inferInsert,
                validationRollupRow('VAL_A', recent, 'day') as typeof validationRollupDaily.$inferInsert,
            ]);

        const outcomes = await pruneExpired(
            db,
            retentionPolicies({ retention: 90, nodeCoverage: 90, nodePeerListing: 90, hourly: 90, daily: 0 }),
        );
        const deleted = Object.fromEntries(outcomes.map((o) => [o.label, o.deleted]));
        expect(deleted.ledger).toBe(1);
        expect(deleted.collector_event).toBe(1);
        expect(deleted.observer_status).toBe(1);
        expect(deleted.node_state).toBe(1);
        expect(deleted.validation_rollup_hourly).toBe(1);
        expect(outcomes.find((o) => o.label === 'validation_rollup_daily')).toEqual({
            label: 'validation_rollup_daily',
            deleted: 0,
            keptForever: true,
        });

        expect(await db.select().from(ledger)).toHaveLength(1);
        expect(await db.select().from(collectorEvent)).toHaveLength(1);
        expect(await db.select().from(observerStatus)).toHaveLength(1);
        expect(await db.select().from(nodeState)).toHaveLength(1);
        expect(await db.select().from(validationRollupHourly)).toHaveLength(1);
        // A daily window of 0 keeps the long-range trend store forever.
        expect(await db.select().from(validationRollupDaily)).toHaveLength(2);
    });

    it('keeps the open crawl run and open sessions, deleting only closed rows past the window', async () => {
        const db = h.db;
        const old = new Date(Date.now() - 100 * DAY);

        await db.insert(node).values({ publicKey: 'NODE_A', firstSeen: old }).onConflictDoNothing();
        // One session closed long past the window, and one still open, opened just as long ago.
        await db.insert(nodeConnectionSession).values([
            { nodePublicKey: 'NODE_A', endpointUrl: 'wss://a', openedAt: old, closedAt: old, closeReason: 'close' },
            { nodePublicKey: 'NODE_A', endpointUrl: 'wss://a', openedAt: old },
        ]);
        // One crawl finished past the window, and one still running since long ago.
        await db.insert(crawlRun).values([{ startedAt: old, finishedAt: old, result: 'success' }, { startedAt: old }]);

        const outcomes = await pruneExpired(
            db,
            retentionPolicies({ retention: 90, nodeCoverage: 90, nodePeerListing: 90, hourly: 90, daily: 0 }),
        );
        const deleted = Object.fromEntries(outcomes.map((o) => [o.label, o.deleted]));
        expect(deleted.node_connection_session).toBe(1);
        expect(deleted.crawl_run).toBe(1);

        const sessions = await db.select().from(nodeConnectionSession);
        expect(sessions).toHaveLength(1);
        expect(firstRow(sessions).closedAt).toBeNull();
        const runs = await db.select().from(crawlRun);
        expect(runs).toHaveLength(1);
        expect(firstRow(runs).finishedAt).toBeNull();
    });

    it('deletes only node coverage epochs superseded before their retention cutoff', async () => {
        const db = h.db;
        const epochStart = new Date(Date.now() - 200 * DAY);
        const old = new Date(Date.now() - 100 * DAY);
        const recent = new Date(Date.now() - 1 * DAY);

        await db.insert(node).values([
            { publicKey: 'NODE_CLOSED_OLD', firstSeen: epochStart },
            { publicKey: 'NODE_CLOSED_OLD_2', firstSeen: epochStart },
            { publicKey: 'NODE_CLOSED_RECENT', firstSeen: epochStart },
            { publicKey: 'NODE_OPEN', firstSeen: epochStart },
        ]);
        await db.insert(nodeCoverage).values([
            {
                nodePublicKey: 'NODE_CLOSED_OLD',
                epochStart,
                lastSeenAt: old,
                supersededAt: old,
            },
            {
                nodePublicKey: 'NODE_CLOSED_OLD_2',
                epochStart,
                lastSeenAt: old,
                supersededAt: old,
            },
            {
                nodePublicKey: 'NODE_CLOSED_RECENT',
                epochStart,
                lastSeenAt: recent,
                supersededAt: recent,
            },
            {
                nodePublicKey: 'NODE_OPEN',
                epochStart,
                lastSeenAt: recent,
            },
        ]);

        const nodeCoverageOnly = retentionPolicies({
            retention: 0,
            hourly: 90,
            daily: 0,
            nodeCoverage: 90,
            nodePeerListing: 90,
        }).filter((policy) => policy.label === 'node_coverage');
        const outcomes = await pruneExpired(db, nodeCoverageOnly, 1);
        const repeatedOutcomes = await pruneExpired(db, nodeCoverageOnly, 1);

        expect(outcomes).toEqual([{ label: 'node_coverage', deleted: 2, keptForever: false }]);
        expect(repeatedOutcomes).toEqual([{ label: 'node_coverage', deleted: 0, keptForever: false }]);
        expect(
            (await db.select().from(nodeCoverage).orderBy(nodeCoverage.nodePublicKey)).map((row) => ({
                nodePublicKey: row.nodePublicKey,
                supersededAt: row.supersededAt,
            })),
        ).toEqual([
            { nodePublicKey: 'NODE_CLOSED_RECENT', supersededAt: recent },
            { nodePublicKey: 'NODE_OPEN', supersededAt: null },
        ]);
    });

    it('prunes only closed peer-listing intervals and honors its independent keep-forever window', async () => {
        const db = h.db;
        const epochStart = new Date(Date.now() - 200 * DAY);
        const old = new Date(Date.now() - 100 * DAY);
        const recent = new Date(Date.now() - 1 * DAY);
        await db.insert(node).values(
            ['SOURCE', 'OLD', 'RECENT', 'OPEN', 'FOREVER'].map((publicKey) => ({
                publicKey,
                firstSeen: epochStart,
            })),
        );
        await db.insert(nodePeerListing).values([
            {
                sourceNodePublicKey: 'SOURCE',
                listedNodePublicKey: 'OLD',
                epochStart,
                lastSeenAt: old,
                supersededAt: old,
            },
            {
                sourceNodePublicKey: 'SOURCE',
                listedNodePublicKey: 'RECENT',
                epochStart,
                lastSeenAt: recent,
                supersededAt: recent,
            },
            {
                sourceNodePublicKey: 'SOURCE',
                listedNodePublicKey: 'OPEN',
                epochStart,
                lastSeenAt: old,
            },
        ]);

        const topologyOnly = retentionPolicies({
            retention: 0,
            nodeCoverage: 0,
            nodePeerListing: 90,
            hourly: 0,
            daily: 0,
        }).filter((policy) => policy.label === 'node_peer_listing');
        expect(await pruneExpired(db, topologyOnly)).toEqual([
            { label: 'node_peer_listing', deleted: 1, keptForever: false },
        ]);
        expect((await db.select().from(nodePeerListing)).map((row) => row.listedNodePublicKey).sort()).toEqual([
            'OPEN',
            'RECENT',
        ]);

        await db.insert(nodePeerListing).values({
            sourceNodePublicKey: 'SOURCE',
            listedNodePublicKey: 'FOREVER',
            epochStart,
            lastSeenAt: old,
            supersededAt: old,
        });

        const keepForever = retentionPolicies({
            retention: 0,
            nodeCoverage: 0,
            nodePeerListing: 0,
            hourly: 0,
            daily: 0,
        }).filter((policy) => policy.label === 'node_peer_listing');
        expect(await pruneExpired(db, keepForever)).toEqual([
            { label: 'node_peer_listing', deleted: 0, keptForever: true },
        ]);
        expect((await db.select().from(nodePeerListing)).some((row) => row.listedNodePublicKey === 'FOREVER')).toBe(
            true,
        );
    });

    it('keeps a table forever when its window is 0', async () => {
        const db = h.db;
        await seedLedger(db, 1, new Date(Date.now() - 100 * DAY));

        const outcomes = await pruneExpired(
            db,
            retentionPolicies({ retention: 0, nodeCoverage: 90, nodePeerListing: 90, hourly: 90, daily: 0 }),
        );
        expect(outcomes.find((o) => o.label === 'ledger')).toEqual({ label: 'ledger', deleted: 0, keptForever: true });
        expect(await db.select().from(ledger)).toHaveLength(1);
    });

    it('drains a table larger than the delete batch size', async () => {
        const db = h.db;
        const old = new Date(Date.now() - 100 * DAY);
        for (let i = 1; i <= 5; i += 1) {
            await seedLedger(db, i, old);
        }
        const ledgerOnly = retentionPolicies({
            retention: 90,
            nodeCoverage: 90,
            nodePeerListing: 90,
            hourly: 90,
            daily: 0,
        }).filter((p) => p.label === 'ledger');

        // Batch size 2 over 5 eligible rows exercises the multi-batch loop (2, 2, 1) until the table drains.
        const [outcome] = await pruneExpired(db, ledgerOnly, 2);
        expect(outcome?.deleted).toBe(5);
        expect(await db.select().from(ledger)).toHaveLength(0);
    });
});
