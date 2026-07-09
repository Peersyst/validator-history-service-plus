import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import { eq, sql } from 'drizzle-orm';
import pg from 'pg';
import { pruneOps, runValidationCompaction } from '../src/repositories/compaction.ts';
import type { Db } from '../src/db.ts';
import {
    collectorEvent,
    ledger,
    observerStatus,
    validation,
    validationRollupDaily,
    validationRollupHourly,
    validator,
} from '../src/schema/index.ts';
import { describeDb, ensureValidationPartition, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

// Seeding helpers. Validator master keys are opaque text here: these tests exercise aggregation and
// retention, not key canonicalization, so short labels keep the fixtures readable.
async function seedValidator(db: Db, masterKey: string): Promise<void> {
    await db
        .insert(validator)
        .values({ masterKey, firstSeen: new Date('2026-01-01T00:00:00.000Z') })
        .onConflictDoNothing();
}

async function seedLedger(db: Db, ledgerIndex: number, closeTime: string, ledgerHash: string): Promise<void> {
    await db.insert(ledger).values({ ledgerIndex, closeTime: new Date(closeTime), ledgerHash, txnCount: 0 });
}

async function seedValidation(
    db: Db,
    args: {
        readonly masterKey: string;
        readonly ledgerIndex: number;
        readonly ledgerHash: string;
        readonly status: 'full' | 'partial';
        readonly arrivalTime: string;
    },
): Promise<void> {
    await ensureValidationPartition(db, args.ledgerIndex);
    await db.insert(validation).values({
        validatorMasterKey: args.masterKey,
        ledgerIndex: args.ledgerIndex,
        ledgerHash: args.ledgerHash,
        status: args.status,
        arrivalTime: new Date(args.arrivalTime),
    });
}

async function partitionNames(db: Db): Promise<string[]> {
    const res = await db.execute(
        sql`select c.relname as name
            from pg_inherits i
            join pg_class c on c.oid = i.inhrelid
            join pg_class p on p.oid = i.inhparent
            where p.relname = 'validation'
            order by c.relname`,
    );
    return (res.rows as unknown as ReadonlyArray<{ name: string }>).map((row) => row.name);
}

async function dropAllValidationPartitions(db: Db): Promise<void> {
    for (const name of await partitionNames(db)) {
        await db.execute(sql.raw(`drop table if exists "${name}"`));
    }
}

async function hourlyRows(db: Db) {
    return db.select().from(validationRollupHourly);
}

function findHour(rows: Awaited<ReturnType<typeof hourlyRows>>, masterKey: string, hourIso: string) {
    return rows.find(
        (r) => r.validatorMasterKey === masterKey && r.hourStart.getTime() === new Date(hourIso).getTime(),
    );
}

describeDb('validation compaction', () => {
    let h: TestDb;

    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
        await dropAllValidationPartitions(h.db);
    });

    afterAll(async () => {
        await h.stop();
    });

    it('aggregates every hourly column across complete partitions', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedValidator(db, 'VAL_B');

        // Complete partition p0 [0,512): hour 01:00.
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 101, '2026-03-01T01:10:00.000Z', 'h101');
        await seedLedger(db, 102, '2026-03-01T01:20:00.000Z', 'h102');
        // Complete partition p1 [512,1024): hour 02:00.
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await seedLedger(db, 601, '2026-03-01T02:30:00.000Z', 'h601');
        // Active partition p2 [1024,1536): sets the upper coverage frontier at 05:00.
        await seedLedger(db, 1024, '2026-03-01T05:00:00.000Z', 'h1024');
        await ensureValidationPartition(db, 1024);

        // Validator A, hour 01:00.
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 101,
            ledgerHash: 'h101',
            status: 'full',
            arrivalTime: '2026-03-01T01:10:01.500Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 102,
            ledgerHash: 'h102',
            status: 'partial',
            arrivalTime: '2026-03-01T01:20:05.000Z',
        });
        // Validator A, hour 02:00: an in-bucket full, a full with no ledger (arr_unknown), and a divergent full.
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 600,
            ledgerHash: 'h600',
            status: 'full',
            arrivalTime: '2026-03-01T02:00:06.000Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 605,
            ledgerHash: 'hNoLedger',
            status: 'full',
            arrivalTime: '2026-03-01T02:40:00.000Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 601,
            ledgerHash: 'hDivergent',
            status: 'full',
            arrivalTime: '2026-03-01T02:30:40.000Z',
        });
        // Validator B, hour 01:00: a sub-second full and a negative-delta full (arrives before close).
        await seedValidation(db, {
            masterKey: 'VAL_B',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.800Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_B',
            ledgerIndex: 101,
            ledgerHash: 'h101',
            status: 'full',
            arrivalTime: '2026-03-01T01:09:59.800Z',
        });

        const result = await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(result.hoursRecomputed).toBe(2);
        expect(result.recomputeSkipped).toBe(false);

        const rows = await hourlyRows(db);

        const a1 = findHour(rows, 'VAL_A', '2026-03-01T01:00:00.000Z');
        expect(a1).toMatchObject({
            signedFull: 2,
            signedPartial: 1,
            divergent: 0,
            ledgersObserved: 3,
            arrLt500ms: 1,
            arrLt1s: 0,
            arrLt2s: 1,
            arrLt4s: 0,
            arrLt8s: 0,
            arrLt30s: 0,
            arrGte30s: 0,
            arrUnknown: 0,
        });

        const a2 = findHour(rows, 'VAL_A', '2026-03-01T02:00:00.000Z');
        expect(a2).toMatchObject({
            signedFull: 3,
            signedPartial: 0,
            divergent: 1,
            ledgersObserved: 2,
            arrLt500ms: 0,
            arrLt1s: 0,
            arrLt2s: 0,
            arrLt4s: 0,
            arrLt8s: 1,
            arrLt30s: 0,
            arrGte30s: 1,
            arrUnknown: 1,
        });

        const b1 = findHour(rows, 'VAL_B', '2026-03-01T01:00:00.000Z');
        expect(b1).toMatchObject({
            signedFull: 2,
            signedPartial: 0,
            divergent: 0,
            ledgersObserved: 3,
            arrLt500ms: 1,
            arrLt1s: 1,
            arrLt2s: 0,
        });
    });

    it('aggregates an hour whose ledgers straddle a partition boundary', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');

        // Hour 01:00 spans p0 (index 500) and p1 (index 520).
        await seedLedger(db, 500, '2026-03-01T01:00:00.000Z', 'h500');
        await seedLedger(db, 520, '2026-03-01T01:40:00.000Z', 'h520');
        // Active p2 pushes the frontier past hour 01:00.
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z', 'h1024');
        await ensureValidationPartition(db, 1024);

        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 500,
            ledgerHash: 'h500',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 520,
            ledgerHash: 'h520',
            status: 'full',
            arrivalTime: '2026-03-01T01:40:00.300Z',
        });

        await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        const row = findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z');
        expect(row).toMatchObject({ signedFull: 2, ledgersObserved: 2, arrLt500ms: 2 });
    });

    it('is idempotent: a second run over unchanged raw skips and preserves rows', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 200, '2026-03-01T02:00:00.000Z', 'h200');
        await seedLedger(db, 512, '2026-03-01T03:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 512);
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 200,
            ledgerHash: 'h200',
            status: 'full',
            arrivalTime: '2026-03-01T02:00:00.300Z',
        });

        const first = await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(first.hoursRecomputed).toBe(2);
        expect(first.recomputeSkipped).toBe(false);
        const before = await hourlyRows(db);

        const second = await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(second.recomputeSkipped).toBe(true);
        expect(second.hoursRecomputed).toBe(0);
        const after = await hourlyRows(db);

        expect(after).toEqual(before);
    });

    it('absorbs a late raw row only after coverage advances', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        // Complete partition p0 [0,512): hours 01:00 and 02:00, both with data so the newest covered hour
        // has a stored row and the cheap idle-tick skip can engage.
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 101, '2026-03-01T01:30:00.000Z', 'h101');
        await seedLedger(db, 200, '2026-03-01T02:00:00.000Z', 'h200');
        // Active p1 [512,1024): frontier at 03:00, so 01:00 and 02:00 are covered.
        await seedLedger(db, 512, '2026-03-01T03:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 512);
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 200,
            ledgerHash: 'h200',
            status: 'full',
            arrivalTime: '2026-03-01T02:00:00.300Z',
        });

        await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedFull).toBe(1);

        // Late raw for hour 01:00 lands in the still-present p0.
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 101,
            ledgerHash: 'h101',
            status: 'full',
            arrivalTime: '2026-03-01T01:30:00.300Z',
        });

        // Coverage has not advanced (newest covered hour 02:00 already stored): the skip hides the late row.
        const skipped = await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(skipped.recomputeSkipped).toBe(true);
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedFull).toBe(1);

        // Advancing coverage with a newer active partition forces a recompute that absorbs the late row.
        await seedLedger(db, 1024, '2026-03-01T04:00:00.000Z', 'h1024');
        await ensureValidationPartition(db, 1024);
        const advanced = await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(advanced.recomputeSkipped).toBe(false);
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedFull).toBe(2);
    });

    it('excludes the first sliver hour that straddles the lower frontier', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        // Oldest present close is 01:30, mid-hour, so hour 01:00 straddles the lower frontier and is dropped.
        await seedLedger(db, 100, '2026-03-01T01:30:00.000Z', 'h100');
        await seedLedger(db, 200, '2026-03-01T02:00:00.000Z', 'h200');
        await seedLedger(db, 512, '2026-03-01T04:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 512);
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:30:00.300Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 200,
            ledgerHash: 'h200',
            status: 'full',
            arrivalTime: '2026-03-01T02:00:00.300Z',
        });

        await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        const rows = await hourlyRows(db);
        expect(findHour(rows, 'VAL_A', '2026-03-01T01:00:00.000Z')).toBeUndefined();
        expect(findHour(rows, 'VAL_A', '2026-03-01T02:00:00.000Z')?.signedFull).toBe(1);
    });

    it('rolls up a complete UTC day and holds back an incomplete one', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        // Three hours of 2026-03-01 in the complete partition p0.
        await seedLedger(db, 100, '2026-03-01T10:00:00.000Z', 'h100');
        await seedLedger(db, 101, '2026-03-01T11:00:00.000Z', 'h101');
        await seedLedger(db, 102, '2026-03-01T12:00:00.000Z', 'h102');
        // Active p1 frontier lands on 2026-03-02, making 2026-03-01 a complete day but 2026-03-02 not.
        await seedLedger(db, 512, '2026-03-02T01:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 512);
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T10:00:00.300Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 101,
            ledgerHash: 'h101',
            status: 'full',
            arrivalTime: '2026-03-01T11:00:00.300Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 102,
            ledgerHash: 'h102',
            status: 'full',
            arrivalTime: '2026-03-01T12:00:00.300Z',
        });

        const result = await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(result.daysRecomputed).toBe(1);

        const daily = await db.select().from(validationRollupDaily);
        expect(daily).toHaveLength(1);
        expect(daily[0]).toMatchObject({
            validatorMasterKey: 'VAL_A',
            signedFull: 3,
            ledgersObserved: 3,
            arrLt500ms: 3,
        });
        expect(daily[0]?.dayStart.getTime()).toBe(new Date('2026-03-01T00:00:00.000Z').getTime());
    });

    it('drops complete partitions beyond keepCount oldest-first and freezes their rollups', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        // Hour 01:00 straddles p0 (index 500) and p1 (index 520).
        await seedLedger(db, 500, '2026-03-01T01:00:00.000Z', 'h500');
        await seedLedger(db, 520, '2026-03-01T01:40:00.000Z', 'h520');
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z', 'h1024');
        await seedLedger(db, 1536, '2026-03-01T05:00:00.000Z', 'h1536');
        await ensureValidationPartition(db, 1536);
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 500,
            ledgerHash: 'h500',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 520,
            ledgerHash: 'h520',
            status: 'full',
            arrivalTime: '2026-03-01T01:40:00.300Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 600,
            ledgerHash: 'h600',
            status: 'full',
            arrivalTime: '2026-03-01T02:00:00.300Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 1024,
            ledgerHash: 'h1024',
            status: 'full',
            arrivalTime: '2026-03-01T03:00:00.300Z',
        });

        // W = 512 keeps 2 complete partitions; p0, p1, p2 are complete (p3 active), so the oldest (p0) drops.
        const result = await runValidationCompaction(db, { hotWindowLedgers: 512 });
        expect(result.partitionsDropped).toBe(1);
        expect(result.partitionsSkippedOnLock).toBe(0);

        const names = await partitionNames(db);
        expect(names).not.toContain('validation_p0');
        expect(names).toEqual(expect.arrayContaining(['validation_p512', 'validation_p1024', 'validation_p1536']));

        // The straddling hour rolled up to signedFull=2 before p0 dropped; its raw for index 500 is now gone.
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedFull).toBe(2);
        const survivingRaw = await db.select().from(validation).where(eq(validation.ledgerIndex, 520));
        expect(survivingRaw).toHaveLength(1);

        // A second run cannot recompute hour 01:00 (now below the lower frontier), so its frozen row holds
        // at 2 even though a recompute over surviving raw would see only index 520.
        await runValidationCompaction(db, { hotWindowLedgers: 512 });
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedFull).toBe(2);
    });

    it('skips a partition drop that cannot take its lock, then drops it on the next run', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z', 'h1024');
        await seedLedger(db, 1536, '2026-03-01T05:00:00.000Z', 'h1536');
        await ensureValidationPartition(db, 100);
        await ensureValidationPartition(db, 600);
        await ensureValidationPartition(db, 1024);
        await ensureValidationPartition(db, 1536);
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });

        // A second connection holds ACCESS SHARE on the partitioned parent, blocking the parent lock that
        // DROP needs. The drop's 2s lock_timeout fires and the run reports the skip.
        const blocker = new pg.Pool({ connectionString: h.connectionString });
        const client = await blocker.connect();
        await client.query('begin');
        await client.query('select count(*) from validation');

        try {
            const skipped = await runValidationCompaction(db, { hotWindowLedgers: 512 });
            expect(skipped.partitionsSkippedOnLock).toBe(1);
            expect(skipped.partitionsDropped).toBe(0);
            expect(await partitionNames(db)).toContain('validation_p0');
        } finally {
            await client.query('rollback');
            client.release();
            await blocker.end();
        }

        const dropped = await runValidationCompaction(db, { hotWindowLedgers: 512 });
        expect(dropped.partitionsDropped).toBe(1);
        expect(await partitionNames(db)).not.toContain('validation_p0');
    });

    it('returns an all-zero summary when fewer than two partitions exist', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });

        const result = await runValidationCompaction(db, { hotWindowLedgers: 512 });
        expect(result).toEqual({
            hoursRecomputed: 0,
            daysRecomputed: 0,
            partitionsDropped: 0,
            partitionsSkippedOnLock: 0,
            recomputeSkipped: false,
            dropsWithheldNoCoverage: false,
        });

        // Raw is untouched: nothing was rolled up or dropped.
        expect(await db.select().from(validation)).toHaveLength(1);
        expect(await hourlyRows(db)).toHaveLength(0);
    });

    it('withholds drops when no ledger row anchors the oldest partition, then drops once it recovers', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');

        // p0 [0,512): validations kept arriving but the ledger-close stream was down, so no ledger row
        // dates any index in [0,512). oldest_min cannot be anchored, so coverage is null.
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 200,
            ledgerHash: 'h200',
            status: 'full',
            arrivalTime: '2026-03-01T01:30:00.300Z',
        });
        // Complete partitions p512 and p1024 carry normal ledger coverage, plus active p1536. keepCount is
        // 2, so without the guard dropExpiredPartitions would drop the oldest p0.
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 600,
            ledgerHash: 'h600',
            status: 'full',
            arrivalTime: '2026-03-01T02:00:00.300Z',
        });
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z', 'h1024');
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 1024,
            ledgerHash: 'h1024',
            status: 'full',
            arrivalTime: '2026-03-01T03:00:00.300Z',
        });
        await seedLedger(db, 1536, '2026-03-01T05:00:00.000Z', 'h1536');
        await ensureValidationPartition(db, 1536);

        // Coverage is null: aggregation is skipped and the drop is withheld, so p0 and its raw survive.
        const withheld = await runValidationCompaction(db, { hotWindowLedgers: 512 });
        expect(withheld.dropsWithheldNoCoverage).toBe(true);
        expect(withheld.recomputeSkipped).toBe(false);
        expect(withheld.hoursRecomputed).toBe(0);
        expect(withheld.partitionsDropped).toBe(0);
        expect(await partitionNames(db)).toContain('validation_p0');
        expect(await hourlyRows(db)).toHaveLength(0);

        // The ledger-close stream recovers: the missing ledger rows for p0's range arrive.
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 200, '2026-03-01T01:30:00.000Z', 'h200');

        // Coverage is anchored again: hour 01:00 rolls up over p0's raw before the now-permitted drop.
        const recovered = await runValidationCompaction(db, { hotWindowLedgers: 512 });
        expect(recovered.dropsWithheldNoCoverage).toBe(false);
        expect(recovered.hoursRecomputed).toBeGreaterThan(0);
        expect(recovered.partitionsDropped).toBe(1);
        expect(await partitionNames(db)).not.toContain('validation_p0');
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedFull).toBe(2);
    });
});

describeDb('ops pruning', () => {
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

    function rollupRow(over: { validatorMasterKey: string; time: Date; isDaily: boolean }) {
        const base = {
            validatorMasterKey: over.validatorMasterKey,
            signedFull: 0,
            signedPartial: 0,
            divergent: 0,
            ledgersObserved: 0,
            arrLt500ms: 0,
            arrLt1s: 0,
            arrLt2s: 0,
            arrLt4s: 0,
            arrLt8s: 0,
            arrLt30s: 0,
            arrGte30s: 0,
            arrUnknown: 0,
        };
        return over.isDaily ? { ...base, dayStart: over.time } : { ...base, hourStart: over.time };
    }

    it('deletes rows past retention, keeps recent rows, and keeps daily forever at 0', async () => {
        const db = h.db;
        const old = new Date(Date.now() - 100 * 86_400_000);
        const recent = new Date(Date.now() - 1 * 86_400_000);

        await db.insert(validator).values({ masterKey: 'VAL_A', firstSeen: old }).onConflictDoNothing();
        await db.insert(collectorEvent).values([
            { observedAt: old, kind: 'test' },
            { observedAt: recent, kind: 'test' },
        ]);
        await db.insert(observerStatus).values([{ observedAt: old }, { observedAt: recent }]);
        await db
            .insert(validationRollupHourly)
            .values([
                rollupRow({
                    validatorMasterKey: 'VAL_A',
                    time: old,
                    isDaily: false,
                }) as typeof validationRollupHourly.$inferInsert,
                rollupRow({
                    validatorMasterKey: 'VAL_A',
                    time: recent,
                    isDaily: false,
                }) as typeof validationRollupHourly.$inferInsert,
            ]);
        await db
            .insert(validationRollupDaily)
            .values([
                rollupRow({
                    validatorMasterKey: 'VAL_A',
                    time: old,
                    isDaily: true,
                }) as typeof validationRollupDaily.$inferInsert,
                rollupRow({
                    validatorMasterKey: 'VAL_A',
                    time: recent,
                    isDaily: true,
                }) as typeof validationRollupDaily.$inferInsert,
            ]);

        const summary = await pruneOps(db, { opsRetentionDays: 90, hourlyRetentionDays: 90, dailyRetentionDays: 0 });
        expect(summary).toEqual({
            collectorEventsDeleted: 1,
            observerStatusDeleted: 1,
            hourlyRollupsDeleted: 1,
            dailyRollupsDeleted: 0,
            probeHourlyRollupsDeleted: 0,
            probeDailyRollupsDeleted: 0,
        });

        expect(await db.select().from(collectorEvent)).toHaveLength(1);
        expect(await db.select().from(observerStatus)).toHaveLength(1);
        expect(await db.select().from(validationRollupHourly)).toHaveLength(1);
        // dailyRetentionDays 0 keeps the daily rollup forever.
        expect(await db.select().from(validationRollupDaily)).toHaveLength(2);
    });

    it('prunes the daily rollup when a positive retention is set', async () => {
        const db = h.db;
        const old = new Date(Date.now() - 100 * 86_400_000);
        const recent = new Date(Date.now() - 1 * 86_400_000);
        await db.insert(validator).values({ masterKey: 'VAL_A', firstSeen: old }).onConflictDoNothing();
        await db
            .insert(validationRollupDaily)
            .values([
                rollupRow({
                    validatorMasterKey: 'VAL_A',
                    time: old,
                    isDaily: true,
                }) as typeof validationRollupDaily.$inferInsert,
                rollupRow({
                    validatorMasterKey: 'VAL_A',
                    time: recent,
                    isDaily: true,
                }) as typeof validationRollupDaily.$inferInsert,
            ]);

        const summary = await pruneOps(db, { opsRetentionDays: 90, hourlyRetentionDays: 90, dailyRetentionDays: 90 });
        expect(summary.dailyRollupsDeleted).toBe(1);
        expect(await db.select().from(validationRollupDaily)).toHaveLength(1);
    });
});
