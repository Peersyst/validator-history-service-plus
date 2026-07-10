import { createHash } from 'node:crypto';
import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import { eq, sql } from 'drizzle-orm';
import pg from 'pg';
import { runValidationCompaction as runValidationCompactionRepository } from '../src/repositories/compaction.ts';
import { insertValidations as insertValidationRows } from '../src/repositories/validators.ts';
import {
    acquireValidationRetentionSharedLock,
    loadValidationRawFloor,
} from '../src/repositories/validation-retention.ts';
import { VALIDATION_PARTITION_LEDGERS } from '../src/partitioning.ts';
import type { Db } from '../src/db.ts';
import {
    ledger,
    negativeUnl,
    publisher,
    publisherManifest,
    unlList,
    unlListEntry,
    validation,
    validationRollupDaily,
    validationRollupHourly,
    validationRetentionState,
    validator,
} from '../src/schema/index.ts';
import { describeDb, ensureValidationPartition, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

const PUBLISHER_A = 'A'.repeat(66);
const PUBLISHER_B = 'B'.repeat(66);

// Seeding helpers. Validator master keys are opaque text here: these tests exercise aggregation and
// retention, not key canonicalization, so short labels keep the fixtures readable.
async function seedValidator(db: Db, masterKey: string): Promise<void> {
    await db
        .insert(validator)
        .values({ masterKey, firstSeen: new Date('2026-01-01T00:00:00.000Z') })
        .onConflictDoNothing();
}

function canonicalLedgerHash(value: string): string {
    if (/^[0-9A-F]{64}$/.test(value)) return value;
    const ledgerLabel = /^h(\d+)$/i.exec(value);
    if (ledgerLabel?.[1] !== undefined) {
        return Number(ledgerLabel[1]).toString(16).toUpperCase().padStart(64, '0');
    }
    return createHash('sha256').update(value).digest('hex').toUpperCase();
}

async function seedLedger(db: Db, ledgerIndex: number, closeTime: string, ledgerHash: string): Promise<void> {
    await db.insert(ledger).values({
        ledgerIndex,
        closeTime: new Date(closeTime),
        ledgerHash: canonicalLedgerHash(ledgerHash),
        txnCount: 0,
    });
}

async function seedCanonicalLedgerRange(
    db: Db,
    lowerLedgerIndex: number,
    upperLedgerIndex: number,
    closeTime: Date,
): Promise<void> {
    await db.execute(sql`
        insert into public.ledger (ledger_index, ledger_hash, close_time, txn_count)
        select candidate, upper(lpad(to_hex(candidate), 64, '0')), ${closeTime}, 0
        from generate_series(${lowerLedgerIndex}::bigint, ${upperLedgerIndex - 1}::bigint) candidate
        on conflict (ledger_index) do nothing
    `);
}

function createGate(): { readonly wait: Promise<void>; readonly open: () => void } {
    let open = (): void => {
        throw new Error('gate opened before initialization');
    };
    const wait = new Promise<void>((resolve) => {
        open = resolve;
    });
    return { wait, open };
}

async function waitForAdvisoryWaiter(db: Db): Promise<void> {
    for (let attempt = 0; attempt < 100; attempt += 1) {
        const result = await db.execute(
            sql`select exists (
                select 1 from pg_locks where locktype = 'advisory' and granted = false
            ) as waiting`,
        );
        const row = result.rows[0];
        if (typeof row === 'object' && row !== null && 'waiting' in row && row.waiting === true) return;
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    throw new Error('compactor did not wait on the validation advisory lock');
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
        ledgerHash: canonicalLedgerHash(args.ledgerHash),
        status: args.status,
        arrivalTime: new Date(args.arrivalTime),
    });
}

function insertValidations(db: Db, rows: Parameters<typeof insertValidationRows>[1]): Promise<void> {
    return insertValidationRows(
        db,
        rows.map((row) => ({ ...row, ledgerHash: canonicalLedgerHash(row.ledgerHash) })),
        { observedAt: new Date('2026-03-02T00:00:00.000Z') },
    );
}

async function partitionNames(db: Db): Promise<string[]> {
    const res = await db.execute(
        sql`select c.relname as name
            from pg_inherits i
            join pg_class c on c.oid = i.inhrelid
            join pg_class p on p.oid = i.inhparent
            join pg_namespace n on n.oid = p.relnamespace
            where n.nspname = 'public' and p.relname = 'validation'
            order by c.relname`,
    );
    return (res.rows as unknown as ReadonlyArray<{ name: string }>).map((row) => row.name);
}

async function runValidationCompaction(
    db: Db,
    opts: { readonly hotWindowLedgers: number },
): ReturnType<typeof runValidationCompactionRepository> {
    await fillCanonicalFixtureGapsAtExcludedFrontier(db);
    return runValidationCompactionRepository(db, opts);
}

// H-02 examples intentionally name only the ledgers relevant to classification. H-03 requires the
// canonical index range itself to be complete, so fill unnamed indexes at the excluded upper frontier:
// they prove continuity without adding rollup opportunities to the hours under assertion.
async function fillCanonicalFixtureGapsAtExcludedFrontier(db: Db): Promise<void> {
    const starts = (await partitionNames(db))
        .flatMap((name) => {
            const match = /^validation_p(\d+)$/.exec(name);
            return match === null ? [] : [Number(match[1])];
        })
        .sort((left, right) => left - right);
    if (starts.length < 2) return;
    const oldestStart = starts[0];
    const activeStart = starts.at(-1);
    if (oldestStart === undefined || activeStart === undefined) return;
    const oldestEnd = oldestStart + VALIDATION_PARTITION_LEDGERS;
    const lowerResult = await db.execute(sql`
        select min(anchor.ledger_index)::float8 as ledger_index
        from (
            select min(v.ledger_index) as ledger_index
            from public.validation v
            where v.ledger_index >= ${oldestStart} and v.ledger_index < ${oldestEnd}
            union all
            select min(l.ledger_index) as ledger_index
            from public.ledger l
            where l.ledger_index >= ${oldestStart} and l.ledger_index < ${oldestEnd}
        ) anchor
    `);
    const lowerRow = lowerResult.rows[0];
    if (typeof lowerRow !== 'object' || lowerRow === null || !('ledger_index' in lowerRow)) return;
    if (typeof lowerRow.ledger_index !== 'number') return;

    const frontierResult = await db.execute(sql`
        select coalesce(
            min(close_time) filter (where ledger_index >= ${activeStart}),
            max(close_time) + interval '1 hour'
        ) as close_time
        from public.ledger
        where ledger_index >= ${lowerRow.ledger_index}
    `);
    const frontierRow = frontierResult.rows[0];
    if (typeof frontierRow !== 'object' || frontierRow === null || !('close_time' in frontierRow)) return;
    const frontierCloseTime =
        frontierRow.close_time instanceof Date
            ? frontierRow.close_time
            : typeof frontierRow.close_time === 'string'
              ? new Date(frontierRow.close_time)
              : null;
    if (frontierCloseTime === null || !Number.isFinite(frontierCloseTime.getTime())) return;

    await db.execute(sql`
        insert into public.ledger (ledger_index, ledger_hash, close_time, txn_count)
        select candidate, upper(lpad(to_hex(candidate), 64, '0')), ${frontierCloseTime}, 0
        from generate_series(${lowerRow.ledger_index}::bigint, ${activeStart - 1}::bigint) candidate
        on conflict (ledger_index) do nothing
    `);
}

async function dropAllValidationPartitions(db: Db): Promise<void> {
    for (const name of await partitionNames(db)) {
        await db.execute(sql`drop table if exists ${sql.identifier('public')}.${sql.identifier(name)}`);
    }
}

async function seedUnl(
    db: Db,
    args: {
        readonly publisherId: string;
        readonly listSequence: number;
        readonly acceptedAt: string;
        readonly effectiveTime?: string;
        readonly expirationTime: string;
        readonly validators: readonly string[];
    },
): Promise<void> {
    await db.insert(publisher).values({ publisherId: args.publisherId }).onConflictDoNothing();
    await db
        .insert(publisherManifest)
        .values({
            publisherId: args.publisherId,
            seq: 1,
            observedAt: new Date(args.acceptedAt),
            manifestHex: `manifest-${args.publisherId}`,
        })
        .onConflictDoNothing();
    await db.insert(unlList).values({
        publisherId: args.publisherId,
        listSequence: args.listSequence,
        version: 1,
        sourceUri: `https://example.test/${args.publisherId}/${args.listSequence}`,
        effectiveTime: args.effectiveTime === undefined ? null : new Date(args.effectiveTime),
        expirationTime: new Date(args.expirationTime),
        acceptedAt: new Date(args.acceptedAt),
        blob: `blob-${args.listSequence}`,
        blobSha256: `sha-${args.listSequence}`,
        signature: `signature-${args.listSequence}`,
        publisherManifestSeq: 1,
    });
    if (args.validators.length > 0) {
        await db.insert(unlListEntry).values(
            args.validators.map((validatorMasterKey) => ({
                publisherId: args.publisherId,
                listSequence: args.listSequence,
                validatorMasterKey,
            })),
        );
    }
}

function seedDefaultUnl(db: Db, validators: readonly string[]): Promise<void> {
    return seedUnl(db, {
        publisherId: PUBLISHER_A,
        listSequence: 1,
        acceptedAt: '2026-01-01T00:00:00.000Z',
        expirationTime: '2027-01-01T00:00:00.000Z',
        validators,
    });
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

    it('writes an opportunity row for an expected validator with zero validations', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_A'],
        });
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 512, '2026-03-01T02:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 100);
        await ensureValidationPartition(db, 512);

        const result = await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        expect(result.kind).toBe('complete');
        expect(result.hoursRecomputed).toBe(1);
        expect(await hourlyRows(db)).toEqual([
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                opportunityCount: 1,
                signedInWindow: 0,
                lateFullOnly: 0,
                partialOnly: 0,
                canonicalFullObserved: 0,
                canonicalPartialOnlyObserved: 0,
                divergent: 0,
            }),
        ]);
    });

    it('discovers validation partitions only from the public parent table', async () => {
        const db = h.db;
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await ensureValidationPartition(db, 100);
        await db.execute(sql`drop schema if exists compaction_shadow cascade`);
        await db.execute(sql`create schema compaction_shadow`);

        try {
            await db.execute(sql`create table compaction_shadow.validation (
                ledger_index bigint not null
            ) partition by range (ledger_index)`);
            await db.execute(sql`create table compaction_shadow.validation_p512
                partition of compaction_shadow.validation for values from (512) to (1024)`);
            await db.execute(sql`create table compaction_shadow.validation_p1024
                partition of compaction_shadow.validation for values from (1024) to (1536)`);

            const result = await runValidationCompaction(db, { hotWindowLedgers: 0 });
            const publicPartition = await db.execute(
                sql`select to_regclass('public.validation_p0') is not null as present`,
            );

            expect(result.partitionsDropped).toBe(0);
            expect(publicPartition.rows).toEqual([expect.objectContaining({ present: true })]);
        } finally {
            await db.execute(sql`drop schema if exists compaction_shadow cascade`);
        }
    });

    it('requests exact internal canonical-ledger gaps before recompute, drop, or floor advance', async () => {
        const db = h.db;
        await seedCanonicalLedgerRange(db, 100, 512, new Date('2026-03-01T01:00:00.000Z'));
        await db.delete(ledger).where(eq(ledger.ledgerIndex, 200));
        await ensureValidationPartition(db, 100);
        await ensureValidationPartition(db, 512);

        const result = await runValidationCompactionRepository(db, { hotWindowLedgers: 0 });

        expect(result).toEqual({
            kind: 'ledger_backfill_required',
            missingLedgerIndexCount: 1,
            missingLedgerIndexes: [200],
            hoursRecomputed: 0,
            daysRecomputed: 0,
            partitionsDropped: 0,
            partitionsSkippedOnLock: 0,
            dropsWithheldNoCoverage: false,
        });
        expect(await partitionNames(db)).toEqual(expect.arrayContaining(['validation_p0', 'validation_p512']));
        expect(await db.select().from(validationRollupHourly)).toHaveLength(0);
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 0 }),
        ]);
    });

    it('reports the total canonical-ledger gap count while bounding the requested index list', async () => {
        const db = h.db;
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await ensureValidationPartition(db, 100);
        await ensureValidationPartition(db, 512);

        const result = await runValidationCompactionRepository(db, { hotWindowLedgers: 0 });

        expect(result.kind).toBe('ledger_backfill_required');
        if (result.kind !== 'ledger_backfill_required') {
            throw new Error('expected bounded ledger gaps');
        }
        expect(result.missingLedgerIndexCount).toBe(411);
        expect(result.missingLedgerIndexes).toHaveLength(100);
        expect(result.missingLedgerIndexes[0]).toBe(101);
        expect(result.missingLedgerIndexes.at(-1)).toBe(200);
    });

    it('withholds drops without requesting backfill when the oldest complete partition has no lower anchor', async () => {
        const db = h.db;
        await ensureValidationPartition(db, 100);
        await ensureValidationPartition(db, 512);
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');

        const result = await runValidationCompactionRepository(db, { hotWindowLedgers: 0 });

        expect(result).toEqual({
            kind: 'complete',
            hoursRecomputed: 0,
            daysRecomputed: 0,
            partitionsDropped: 0,
            partitionsSkippedOnLock: 0,
            dropsWithheldNoCoverage: true,
        });
        expect(await partitionNames(db)).toEqual(expect.arrayContaining(['validation_p0', 'validation_p512']));
    });

    it('takes its compaction snapshot after a waiting shared writer commits', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await seedCanonicalLedgerRange(db, 100, 1536, new Date('2026-03-01T03:00:00.000Z'));
        await db
            .update(ledger)
            .set({
                ledgerHash: canonicalLedgerHash('h100'),
                closeTime: new Date('2026-03-01T01:00:00.000Z'),
            })
            .where(eq(ledger.ledgerIndex, 100));
        await Promise.all([100, 512, 1024, 1536].map((index) => ensureValidationPartition(db, index)));

        const writerReady = createGate();
        const releaseWriter = createGate();
        const writer = db.transaction(async (tx) => {
            await acquireValidationRetentionSharedLock(tx);
            expect(await loadValidationRawFloor(tx)).toBe(0);
            writerReady.open();
            await releaseWriter.wait;
            await tx.insert(validation).values({
                validatorMasterKey: 'VAL_A',
                ledgerIndex: 100,
                ledgerHash: canonicalLedgerHash('h100'),
                status: 'full',
                arrivalTime: new Date('2026-03-01T01:00:00.300Z'),
            });
        });
        await writerReady.wait;

        const compaction = runValidationCompactionRepository(db, { hotWindowLedgers: 512 });
        await waitForAdvisoryWaiter(db);
        releaseWriter.open();
        await writer;
        const result = await compaction;

        expect(result).toMatchObject({ kind: 'complete', partitionsDropped: 1 });
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 1,
            signedInWindow: 1,
        });
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 512 }),
        ]);
        expect(await partitionNames(db)).not.toContain('validation_p0');
    });

    it('drops a catalog-derived partition name as an escaped public identifier', async () => {
        const db = h.db;
        const unusualName = 'validation_p0";select 1;--';
        await seedCanonicalLedgerRange(db, 100, 1536, new Date('2026-03-01T01:00:00.000Z'));
        await Promise.all([100, 512, 1024, 1536].map((index) => ensureValidationPartition(db, index)));
        await db.execute(sql`alter table public.validation_p0 rename to ${sql.identifier(unusualName)}`);

        const result = await runValidationCompactionRepository(db, { hotWindowLedgers: 512 });
        const validatorTable = await db.execute(sql`select to_regclass('public.validator') is not null as present`);

        expect(result).toMatchObject({ kind: 'complete', partitionsDropped: 1 });
        expect(await partitionNames(db)).not.toContain(unusualName);
        expect(validatorTable.rows).toEqual([expect.objectContaining({ present: true })]);
    });

    it('unions validators across publishers and deduplicates validators listed by both', async () => {
        const db = h.db;
        await Promise.all(['VAL_A', 'VAL_B', 'VAL_C'].map((masterKey) => seedValidator(db, masterKey)));
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_A', 'VAL_B'],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_B,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_B', 'VAL_C'],
        });
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 512, '2026-03-01T02:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 100);
        await ensureValidationPartition(db, 512);

        const result = await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        expect(result.kind).toBe('complete');
        expect(
            (await hourlyRows(db))
                .map((row) => ({ key: row.validatorMasterKey, opportunities: row.opportunityCount }))
                .sort((left, right) => left.key.localeCompare(right.key)),
        ).toEqual([
            { key: 'VAL_A', opportunities: 1 },
            { key: 'VAL_B', opportunities: 1 },
            { key: 'VAL_C', opportunities: 1 },
        ]);
    });

    it('withholds recompute and partition drops when a covered ledger has no eligible UNL list', async () => {
        const db = h.db;
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z', 'h1024');
        await seedLedger(db, 1536, '2026-03-01T04:00:00.000Z', 'h1536');
        await Promise.all([100, 600, 1024, 1536].map((index) => ensureValidationPartition(db, index)));

        const result = await runValidationCompaction(db, { hotWindowLedgers: 512 });

        expect(result).toMatchObject({
            kind: 'unl_coverage_required',
            hoursRecomputed: 0,
            daysRecomputed: 0,
            partitionsDropped: 0,
        });
        expect(await partitionNames(db)).toContain('validation_p0');
        expect(await hourlyRows(db)).toHaveLength(0);
    });

    it('treats an empty expected set caused by NegativeUNL as complete UNL coverage', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_DISABLED');
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_DISABLED'],
        });
        await db.insert(negativeUnl).values({ validatorMasterKey: 'VAL_DISABLED', disabledFromIndex: 100 });
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 512, '2026-03-01T02:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 100);
        await ensureValidationPartition(db, 512);

        const result = await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        expect(result.kind).toBe('complete');
        expect(await hourlyRows(db)).toHaveLength(0);
    });

    it('selects the highest eligible sequence using effective_time, accepted_at fallback, and expiration', async () => {
        const db = h.db;
        await Promise.all(['VAL_OLD', 'VAL_NEW', 'VAL_EFFECTIVE'].map((masterKey) => seedValidator(db, masterKey)));
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-01T03:00:00.000Z',
            validators: ['VAL_OLD'],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 2,
            acceptedAt: '2026-03-01T00:30:00.000Z',
            expirationTime: '2026-03-01T02:00:00.000Z',
            validators: ['VAL_NEW'],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 3,
            acceptedAt: '2026-03-01T00:15:00.000Z',
            effectiveTime: '2026-03-01T02:30:00.000Z',
            expirationTime: '2026-03-01T04:00:00.000Z',
            validators: ['VAL_EFFECTIVE'],
        });
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 200, '2026-03-01T02:00:00.000Z', 'h200');
        await seedLedger(db, 201, '2026-03-01T02:30:00.000Z', 'h201');
        await seedLedger(db, 512, '2026-03-01T04:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 100);
        await ensureValidationPartition(db, 512);

        await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        expect(
            (await hourlyRows(db))
                .map((row) => ({ key: row.validatorMasterKey, hour: row.hourStart.toISOString() }))
                .sort((left, right) => left.key.localeCompare(right.key)),
        ).toEqual([
            { key: 'VAL_EFFECTIVE', hour: '2026-03-01T02:00:00.000Z' },
            { key: 'VAL_NEW', hour: '2026-03-01T01:00:00.000Z' },
            { key: 'VAL_OLD', hour: '2026-03-01T02:00:00.000Z' },
        ]);
    });

    it('excludes NegativeUNL intervals using the half-open ledger range and keeps null open', async () => {
        const db = h.db;
        await Promise.all(['VAL_CLOSED', 'VAL_OPEN'].map((masterKey) => seedValidator(db, masterKey)));
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_CLOSED', 'VAL_OPEN'],
        });
        await db.insert(negativeUnl).values([
            { validatorMasterKey: 'VAL_CLOSED', disabledFromIndex: 101, disabledToIndex: 102 },
            { validatorMasterKey: 'VAL_OPEN', disabledFromIndex: 101 },
        ]);
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 101, '2026-03-01T01:10:00.000Z', 'h101');
        await seedLedger(db, 102, '2026-03-01T01:20:00.000Z', 'h102');
        await seedLedger(db, 512, '2026-03-01T02:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 100);
        await ensureValidationPartition(db, 512);

        await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        expect(
            (await hourlyRows(db))
                .map((row) => ({ key: row.validatorMasterKey, opportunities: row.opportunityCount }))
                .sort((left, right) => left.key.localeCompare(right.key)),
        ).toEqual([
            { key: 'VAL_CLOSED', opportunities: 2 },
            { key: 'VAL_OPEN', opportunities: 1 },
        ]);
    });

    it('classifies each validator ledger once across duplicates, hashes, timing, and partial promotion', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_A'],
        });
        for (let ledgerIndex = 100; ledgerIndex <= 107; ledgerIndex += 1) {
            const minute = String(ledgerIndex - 100).padStart(2, '0');
            await seedLedger(db, ledgerIndex, `2026-03-01T01:${minute}:00.000Z`, `h${ledgerIndex}`);
        }
        await seedLedger(db, 512, '2026-03-01T02:00:00.000Z', 'h512');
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
            ledgerIndex: 101,
            ledgerHash: 'h101',
            status: 'full',
            arrivalTime: '2026-03-01T01:01:08.000Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 102,
            ledgerHash: 'h102',
            status: 'full',
            arrivalTime: '2026-03-01T01:02:09.000Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 103,
            ledgerHash: 'h103',
            status: 'partial',
            arrivalTime: '2026-03-01T01:03:01.000Z',
        });
        await insertValidations(db, [
            {
                validatorMasterKey: 'VAL_A',
                ledgerIndex: 104,
                ledgerHash: 'h104',
                status: 'partial',
                arrivalTime: new Date('2026-03-01T01:04:00.500Z'),
            },
        ]);
        await insertValidations(db, [
            {
                validatorMasterKey: 'VAL_A',
                ledgerIndex: 104,
                ledgerHash: 'h104',
                status: 'full',
                arrivalTime: new Date('2026-03-01T01:04:01.500Z'),
            },
        ]);
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 105,
            ledgerHash: 'h105',
            status: 'full',
            arrivalTime: '2026-03-01T01:05:02.500Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 105,
            ledgerHash: 'fork105',
            status: 'full',
            arrivalTime: '2026-03-01T01:05:03.000Z',
        });
        const replay = {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 106,
            ledgerHash: 'h106',
            status: 'full' as const,
            arrivalTime: new Date('2026-03-01T01:06:03.500Z'),
        };
        await insertValidations(db, [replay]);
        await insertValidations(db, [replay]);
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 106,
            ledgerHash: 'fork106',
            status: 'partial',
            arrivalTime: '2026-03-01T01:06:04.000Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 107,
            ledgerHash: 'fork107',
            status: 'partial',
            arrivalTime: '2026-03-01T01:07:01.000Z',
        });

        await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 8,
            signedInWindow: 5,
            lateFullOnly: 1,
            partialOnly: 2,
            canonicalFullObserved: 6,
            canonicalPartialOnlyObserved: 1,
            divergent: 3,
            arrLt500ms: 1,
            arrLt1s: 0,
            arrLt2s: 1,
            arrLt4s: 2,
            arrLt8s: 0,
            arrLt30s: 2,
            arrGte30s: 0,
        });
    });

    it('absorbs late raw without coverage advance, converges idempotently, and removes obsolete rows', async () => {
        const db = h.db;
        await Promise.all(['VAL_A', 'VAL_B'].map((masterKey) => seedValidator(db, masterKey)));
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_A'],
        });
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 101, '2026-03-01T01:30:00.000Z', 'h101');
        await seedLedger(db, 512, '2026-03-01T02:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 512);
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });

        await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 2,
            signedInWindow: 1,
        });

        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 101,
            ledgerHash: 'h101',
            status: 'full',
            arrivalTime: '2026-03-01T01:30:00.300Z',
        });
        const lateAbsorbed = await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(lateAbsorbed.hoursRecomputed).toBe(1);
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedInWindow).toBe(2);

        const beforeReplay = await hourlyRows(db);
        await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(await hourlyRows(db)).toEqual(beforeReplay);

        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 2,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_B'],
        });
        await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(await hourlyRows(db)).toEqual([
            expect.objectContaining({
                validatorMasterKey: 'VAL_B',
                opportunityCount: 2,
                signedInWindow: 0,
            }),
        ]);
    });

    it('rebuilds a complete daily rollup as the column-wise sum of hourly rows', async () => {
        const db = h.db;
        const dayStart = new Date('2026-03-01T00:00:00.000Z');
        await seedValidator(db, 'VAL_A');
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_A'],
        });
        const closedLedgers = Array.from({ length: 24 }, (_, hour) => ({
            ledgerIndex: 100 + hour,
            ledgerHash: canonicalLedgerHash(`h${100 + hour}`),
            closeTime: new Date(dayStart.getTime() + hour * 3_600_000),
            txnCount: 0,
        }));
        await db.insert(ledger).values([
            ...closedLedgers,
            {
                ledgerIndex: 512,
                ledgerHash: canonicalLedgerHash('h512'),
                closeTime: new Date('2026-03-02T00:00:00.000Z'),
                txnCount: 0,
            },
        ]);
        await ensureValidationPartition(db, 100);
        await ensureValidationPartition(db, 512);
        await db.insert(validation).values(
            closedLedgers.map((closed) => ({
                validatorMasterKey: 'VAL_A',
                ledgerIndex: closed.ledgerIndex,
                ledgerHash: closed.ledgerHash,
                status: 'full' as const,
                arrivalTime: new Date(closed.closeTime.getTime() + 300),
            })),
        );

        const result = await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        expect(result.daysRecomputed).toBe(1);
        expect(await db.select().from(validationRollupDaily)).toEqual([
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                dayStart,
                opportunityCount: 24,
                signedInWindow: 24,
                lateFullOnly: 0,
                partialOnly: 0,
                canonicalFullObserved: 24,
                canonicalPartialOnlyObserved: 0,
                divergent: 0,
                arrLt500ms: 24,
            }),
        ]);
    });

    it('aggregates every hourly column across complete partitions', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedValidator(db, 'VAL_B');
        await seedDefaultUnl(db, ['VAL_A', 'VAL_B']);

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
        // Validator A, hour 02:00: an in-window full, an unanchored full, and a divergent full.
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

        const rows = await hourlyRows(db);

        const a1 = findHour(rows, 'VAL_A', '2026-03-01T01:00:00.000Z');
        expect(a1).toMatchObject({
            opportunityCount: 3,
            signedInWindow: 2,
            lateFullOnly: 0,
            partialOnly: 1,
            canonicalFullObserved: 2,
            canonicalPartialOnlyObserved: 1,
            divergent: 0,
            arrLt500ms: 1,
            arrLt1s: 0,
            arrLt2s: 1,
            arrLt4s: 0,
            arrLt8s: 0,
            arrLt30s: 0,
            arrGte30s: 0,
        });

        const a2 = findHour(rows, 'VAL_A', '2026-03-01T02:00:00.000Z');
        expect(a2).toMatchObject({
            opportunityCount: 2,
            signedInWindow: 1,
            lateFullOnly: 0,
            partialOnly: 0,
            canonicalFullObserved: 1,
            canonicalPartialOnlyObserved: 0,
            divergent: 1,
            arrLt500ms: 0,
            arrLt1s: 0,
            arrLt2s: 0,
            arrLt4s: 0,
            arrLt8s: 1,
            arrLt30s: 0,
            arrGte30s: 0,
        });

        const b1 = findHour(rows, 'VAL_B', '2026-03-01T01:00:00.000Z');
        expect(b1).toMatchObject({
            opportunityCount: 3,
            signedInWindow: 2,
            lateFullOnly: 0,
            partialOnly: 0,
            canonicalFullObserved: 2,
            canonicalPartialOnlyObserved: 0,
            divergent: 0,
            arrLt500ms: 1,
            arrLt1s: 1,
            arrLt2s: 0,
        });
    });

    it('aggregates an hour whose ledgers straddle a partition boundary', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);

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
        expect(row).toMatchObject({ opportunityCount: 2, signedInWindow: 2, arrLt500ms: 2 });
    });

    it('is idempotent: a second run over unchanged raw recomputes and preserves rows', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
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
        const before = await hourlyRows(db);

        const second = await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(second.hoursRecomputed).toBe(2);
        const after = await hourlyRows(db);

        expect(after).toEqual(before);
    });

    it('absorbs a late raw row without waiting for coverage to advance', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        // Complete partition p0 [0,512): hours 01:00 and 02:00 are both inside the replacement range.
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
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedInWindow).toBe(1);

        // Late raw for hour 01:00 lands in the still-present p0.
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 101,
            ledgerHash: 'h101',
            status: 'full',
            arrivalTime: '2026-03-01T01:30:00.300Z',
        });

        // Coverage has not advanced, but replacement recompute still absorbs the late row.
        const recomputed = await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(recomputed.hoursRecomputed).toBe(2);
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedInWindow).toBe(2);

        // Advancing coverage with a newer active partition forces a recompute that absorbs the late row.
        await seedLedger(db, 1024, '2026-03-01T04:00:00.000Z', 'h1024');
        await ensureValidationPartition(db, 1024);
        await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedInWindow).toBe(2);
    });

    it('excludes the first sliver hour that straddles the lower frontier', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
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
        expect(findHour(rows, 'VAL_A', '2026-03-01T02:00:00.000Z')?.signedInWindow).toBe(1);
    });

    it('holds back a UTC day whose lower frontier starts after midnight', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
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
        expect(result.daysRecomputed).toBe(0);
        expect(await db.select().from(validationRollupDaily)).toHaveLength(0);
    });

    it('drops complete partitions beyond keepCount oldest-first and freezes their rollups', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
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

        // The straddling hour rolled up before p0 dropped; its raw for index 500 is now gone.
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedInWindow).toBe(2);
        const survivingRaw = await db.select().from(validation).where(eq(validation.ledgerIndex, 520));
        expect(survivingRaw).toHaveLength(1);

        // A second run cannot recompute hour 01:00 (now below the lower frontier), so its frozen row holds
        // at 2 even though a recompute over surviving raw would see only index 520.
        await runValidationCompaction(db, { hotWindowLedgers: 512 });
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedInWindow).toBe(2);
    });

    it('skips a partition drop that cannot take its lock, then drops it on the next run', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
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
            expect(await db.select().from(validationRetentionState)).toEqual([
                expect.objectContaining({ rawFloorLedgerIndex: 0 }),
            ]);
        } finally {
            await client.query('rollback');
            client.release();
            await blocker.end();
        }

        const dropped = await runValidationCompaction(db, { hotWindowLedgers: 512 });
        expect(dropped.partitionsDropped).toBe(1);
        expect(await partitionNames(db)).not.toContain('validation_p0');
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 512 }),
        ]);
    });

    it('returns an all-zero summary when fewer than two partitions exist', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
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
            kind: 'complete',
            hoursRecomputed: 0,
            daysRecomputed: 0,
            partitionsDropped: 0,
            partitionsSkippedOnLock: 0,
            dropsWithheldNoCoverage: false,
        });

        // Raw is untouched: nothing was rolled up or dropped.
        expect(await db.select().from(validation)).toHaveLength(1);
        expect(await hourlyRows(db)).toHaveLength(0);
    });

    it('requests ledger backfill when raw anchors make the oldest missing range enumerable, then recovers', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);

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

        // Raw supplies an exact lower anchor, so the compactor requests bounded concrete gaps and preserves p0.
        const withheld = await runValidationCompactionRepository(db, { hotWindowLedgers: 512 });
        expect(withheld.kind).toBe('ledger_backfill_required');
        if (withheld.kind !== 'ledger_backfill_required') {
            throw new Error('expected enumerable ledger gaps');
        }
        expect(withheld.missingLedgerIndexCount).toBeGreaterThan(0);
        expect(withheld.missingLedgerIndexes).toContain(100);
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
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedInWindow).toBe(2);
    });
});
