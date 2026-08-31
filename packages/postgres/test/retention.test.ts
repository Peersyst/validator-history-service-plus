import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import { sql } from 'drizzle-orm';
import { drizzle } from 'drizzle-orm/node-postgres';
import pg from 'pg';
import { pruneExpired, retentionPolicies } from '../src/repositories/retention.ts';
import { loadOrInitializeValidationRetentionState } from '../src/repositories/validation-retention.ts';
import type { Db } from '../src/db.ts';
import {
    collectorEvent,
    crawlRun,
    ledger,
    ledgerBranch,
    node,
    nodeConnectionSession,
    nodePeerListing,
    nodeState,
    observerStatus,
    streamNetworkMismatch,
    validationRollupDaily,
    validationRollupHourly,
    validationRetentionState,
    validator,
} from '../src/schema/index.ts';
import { describeDb, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

const DAY = 86_400_000;

async function waitForLedgerRetentionLockWaiter(db: Db): Promise<void> {
    for (let attempt = 0; attempt < 100; attempt += 1) {
        const result = await db.execute(sql`
            select exists (
                select 1
                from pg_locks waiting
                join pg_class relation on relation.oid = waiting.relation
                join pg_namespace namespace on namespace.oid = relation.relnamespace
                where waiting.granted = false
                    and waiting.mode = 'ShareRowExclusiveLock'
                    and namespace.nspname = 'public'
                    and relation.relname = 'ledger_branch'
            ) as waiting
        `);
        const row = result.rows[0];
        if (typeof row === 'object' && row !== null && 'waiting' in row && row.waiting === true) return;
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    throw new Error('ledger retention did not wait for the in-flight branch insert');
}

// The 15 non-negative validation-rollup counts are all irrelevant to retention, which keys only on the
// time bucket, so zero them and vary only the bucket column.
function validationRollupRow(masterKey: string, time: Date, grain: 'hour' | 'day') {
    const base = {
        validatorMasterKey: masterKey,
        opportunityCount: 0,
        signedInWindow: 0,
        fullInWindowObserved: 0,
        lateFullOnly: 0,
        partialOnly: 0,
        confirmedFullObserved: 0,
        unconfirmedFullObserved: 0,
        validationObserved: 0,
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

    async function seedLedgerBranch(
        db: Db,
        ledgerIndex: number,
        closeTime: Date,
        hashDiscriminator: number = ledgerIndex,
    ): Promise<void> {
        const ledgerHash = hashDiscriminator.toString(16).toUpperCase().padStart(64, '0');
        await db
            .insert(ledgerBranch)
            .values({ ledgerIndex, closeTime, ledgerHash, txnCount: 0, firstCorroboratedAt: closeTime });
    }

    async function seedRawFloor(
        db: Db,
        rawFloorLedgerIndex: number,
        classifiedFloorLedgerIndex: number = rawFloorLedgerIndex,
    ): Promise<void> {
        await db
            .insert(validationRetentionState)
            .values({ rawFloorLedgerIndex, classifiedFloorLedgerIndex })
            .onConflictDoUpdate({
                target: validationRetentionState.singleton,
                set: { rawFloorLedgerIndex, classifiedFloorLedgerIndex },
            });
    }

    it('repairs and loads the complete validation retention state', async () => {
        expect(await loadOrInitializeValidationRetentionState(h.db)).toEqual({
            rawFloorLedgerIndex: 0,
            classifiedFloorLedgerIndex: 0,
            nextRollupHourStart: null,
            initialRollupHourStart: null,
        });

        const nextRollupHourStart = new Date('2026-04-01T02:00:00.000Z');
        const initialRollupHourStart = new Date('2026-04-01T01:00:00.000Z');
        await h.db.update(validationRetentionState).set({
            rawFloorLedgerIndex: 256,
            classifiedFloorLedgerIndex: 512,
            nextRollupHourStart,
            initialRollupHourStart,
        });
        expect(await loadOrInitializeValidationRetentionState(h.db)).toEqual({
            rawFloorLedgerIndex: 256,
            classifiedFloorLedgerIndex: 512,
            nextRollupHourStart,
            initialRollupHourStart,
        });
    });

    it('runs lock-heavy ledger branch retention after independent table policies', () => {
        const policies = retentionPolicies({ retention: 90, nodePeerListing: 1, hourly: 7, daily: 0 });

        expect(policies.at(-1)?.label).toBe('ledger_branch');
        expect(policies.findIndex((policy) => policy.label === 'node_peer_listing')).toBeLessThan(policies.length - 1);
    });

    it('deletes rows older than the window, keeps recent rows, and keeps the daily rollup forever at 0', async () => {
        const db = h.db;
        const old = new Date(Date.now() - 100 * DAY);
        const recent = new Date(Date.now() - 1 * DAY);

        await db.insert(validator).values({ masterKey: 'VAL_A', firstSeen: old }).onConflictDoNothing();
        await db.insert(node).values({ publicKey: 'NODE_A', firstSeen: old }).onConflictDoNothing();
        await seedLedgerBranch(db, 1, old);
        await seedLedgerBranch(db, 2, recent);
        await seedRawFloor(db, 2);
        await db.insert(collectorEvent).values([
            { observedAt: old, kind: 'test' },
            { observedAt: recent, kind: 'test' },
        ]);
        await db.insert(streamNetworkMismatch).values([
            {
                nodePublicKey: 'NODE_A',
                endpointUrl: 'ws://old',
                expectedNetworkId: 0,
                actualNetworkId: 1,
                firstObservedAt: old,
                lastObservedAt: old,
                recentUntil: new Date(old.getTime() + 3_600_000),
            },
            {
                nodePublicKey: 'NODE_A',
                endpointUrl: 'ws://recent',
                expectedNetworkId: 0,
                actualNetworkId: 1,
                firstObservedAt: recent,
                lastObservedAt: recent,
                recentUntil: new Date(recent.getTime() + 3_600_000),
            },
            {
                nodePublicKey: 'NODE_A',
                endpointUrl: 'ws://still-recent',
                expectedNetworkId: 0,
                actualNetworkId: 1,
                firstObservedAt: old,
                lastObservedAt: old,
                recentUntil: new Date(Date.now() + DAY),
            },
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
            retentionPolicies({ retention: 90, nodePeerListing: 90, hourly: 90, daily: 0 }),
        );
        const deleted = Object.fromEntries(outcomes.map((o) => [o.label, o.deleted]));
        expect(deleted.ledger_branch).toBe(1);
        expect(deleted.collector_event).toBe(1);
        expect(deleted.stream_network_mismatch).toBe(1);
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
        expect(await db.select().from(streamNetworkMismatch)).toHaveLength(2);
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
            retentionPolicies({ retention: 90, nodePeerListing: 90, hourly: 90, daily: 0 }),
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
        await seedLedgerBranch(db, 1, new Date(Date.now() - 100 * DAY));

        const outcomes = await pruneExpired(
            db,
            retentionPolicies({ retention: 0, nodePeerListing: 90, hourly: 90, daily: 0 }),
        );
        expect(outcomes.find((o) => o.label === 'ledger_branch')).toEqual({
            label: 'ledger_branch',
            deleted: 0,
            keptForever: true,
        });
        expect(await db.select().from(ledger)).toHaveLength(1);
    });

    it('deletes only old singleton branches below the raw floor when the classified floor is higher', async () => {
        const db = h.db;
        const old = new Date(Date.now() - 100 * DAY);
        await seedLedgerBranch(db, 10, old, 10);
        await seedLedgerBranch(db, 11, old, 11);
        await seedLedgerBranch(db, 11, old, 111);
        await seedLedgerBranch(db, 12, old, 12);
        await seedRawFloor(db, 12, 1024);

        const ledgerOnly = retentionPolicies({
            retention: 90,
            nodePeerListing: 90,
            hourly: 90,
            daily: 0,
        }).filter((policy) => policy.label === 'ledger_branch');
        expect(await pruneExpired(db, ledgerOnly)).toEqual([
            { label: 'ledger_branch', deleted: 1, keptForever: false },
        ]);

        expect(
            (await db.select().from(ledgerBranch).orderBy(ledgerBranch.ledgerIndex, ledgerBranch.ledgerHash)).map(
                ({ ledgerIndex, ledgerHash }) => ({ ledgerIndex, ledgerHash }),
            ),
        ).toEqual([
            { ledgerIndex: 11, ledgerHash: 'B'.padStart(64, '0') },
            { ledgerIndex: 11, ledgerHash: '6F'.padStart(64, '0') },
            { ledgerIndex: 12, ledgerHash: 'C'.padStart(64, '0') },
        ]);
    });

    it('waits for an in-flight second branch before deciding singleton retention', async () => {
        const db = h.db;
        const old = new Date(Date.now() - 100 * DAY);
        await seedLedgerBranch(db, 20, old, 20);
        await seedRawFloor(db, 21);
        const ledgerOnly = retentionPolicies({
            retention: 90,
            nodePeerListing: 90,
            hourly: 90,
            daily: 0,
        }).filter((policy) => policy.label === 'ledger_branch');

        const blocker = new pg.Pool({ connectionString: h.connectionString });
        const blockerDb = drizzle(blocker);
        let releaseTransaction = (): void => undefined;
        const holdTransaction = new Promise<void>((resolve) => {
            releaseTransaction = resolve;
        });
        let markInserted = (): void => undefined;
        const inserted = new Promise<void>((resolve) => {
            markInserted = resolve;
        });
        const blockingTransaction = blockerDb.transaction(async (tx) => {
            await tx.insert(ledgerBranch).values({
                ledgerIndex: 20,
                ledgerHash: 'C8'.padStart(64, '0'),
                closeTime: old,
                txnCount: 0,
                firstCorroboratedAt: old,
            });
            markInserted();
            await holdTransaction;
        });
        try {
            await Promise.race([
                inserted,
                blockingTransaction.then(() => {
                    throw new Error('blocking transaction completed before signaling the insert');
                }),
            ]);
            const pruning = pruneExpired(db, ledgerOnly);
            await waitForLedgerRetentionLockWaiter(db);
            releaseTransaction();
            await blockingTransaction;

            await expect(pruning).resolves.toEqual([{ label: 'ledger_branch', deleted: 0, keptForever: false }]);
            expect(await db.select().from(ledgerBranch)).toHaveLength(2);
        } finally {
            releaseTransaction();
            await blockingTransaction.catch(() => undefined);
            await blocker.end();
        }
    });

    it('drains a table larger than the delete batch size', async () => {
        const db = h.db;
        const old = new Date(Date.now() - 100 * DAY);
        for (let i = 1; i <= 5; i += 1) {
            await seedLedgerBranch(db, i, old);
        }
        await seedRawFloor(db, 6);
        const ledgerOnly = retentionPolicies({
            retention: 90,
            nodePeerListing: 90,
            hourly: 90,
            daily: 0,
        }).filter((p) => p.label === 'ledger_branch');

        // Batch size 2 over 5 eligible rows exercises the multi-batch loop (2, 2, 1) until the table drains.
        const [outcome] = await pruneExpired(db, ledgerOnly, 2);
        expect(outcome?.deleted).toBe(5);
        expect(await db.select().from(ledgerBranch)).toHaveLength(0);
    });
});
