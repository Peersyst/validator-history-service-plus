import { createHash } from 'node:crypto';
import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import { Result, parsePublisherMasterPublicKey, type PublisherMasterPublicKey } from '@vhs-plus/domain';
import { eq, sql } from 'drizzle-orm';
import { drizzle } from 'drizzle-orm/node-postgres';
import pg from 'pg';
import { runValidationCompaction as runValidationCompactionRepository } from '../src/repositories/compaction/validation.ts';
import { insertValidations as insertValidationRows } from '../src/repositories/validators.ts';
import {
    acquireValidationRetentionSharedLock,
    loadOrInitializeValidationRawFloor,
} from '../src/repositories/validation-retention.ts';
import { VALIDATION_PARTITION_LEDGERS } from '../src/validation-partitioning.ts';
import type { Db } from '../src/db.ts';
import {
    ledgerBranch,
    ledgerForkValidation,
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

function publisherMasterPublicKey(value: string): PublisherMasterPublicKey {
    const result = parsePublisherMasterPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

const PUBLISHER_A = publisherMasterPublicKey(`ED${'A'.repeat(64)}`);
const PUBLISHER_B = publisherMasterPublicKey(`ED${'B'.repeat(64)}`);
const PUBLISHER_UNCONFIGURED = publisherMasterPublicKey(`ED${'C'.repeat(64)}`);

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
    await db.insert(ledgerBranch).values({
        ledgerIndex,
        closeTime: new Date(closeTime),
        ledgerHash: canonicalLedgerHash(ledgerHash),
        txnCount: 0,
        firstCorroboratedAt: new Date(closeTime),
    });
}

async function seedLedgerRange(
    db: Db,
    lowerLedgerIndex: number,
    upperLedgerIndex: number,
    closeTime: Date,
): Promise<void> {
    await db.execute(sql`
        insert into public.ledger_branch (
            ledger_index, ledger_hash, close_time, txn_count, first_corroborated_at
        )
        select candidate, upper(lpad(to_hex(candidate), 64, '0')), ${closeTime}, 0, ${closeTime}
        from generate_series(${lowerLedgerIndex}::bigint, ${upperLedgerIndex - 1}::bigint) candidate
        on conflict (ledger_index, ledger_hash) do nothing
    `);
}

async function seedLedgerWindow(
    db: Db,
    lowerLedgerIndex: number,
    upperLedgerIndex: number,
    windowStart: Date,
    windowEnd: Date,
): Promise<void> {
    // Ledger index 0 is rejected by ledger_branch_ledger_index_safe_positive (XRPL ledger indexes are
    // positive). Seed from the first positive index and interpolate across that seeded span, so the oldest
    // covered ledger still lands on the window's opening hour boundary and the coverage math is unchanged.
    const seedStart = Math.max(lowerLedgerIndex, 1);
    await db.execute(sql`
        with candidates as (
            select
                ledger_index,
                ${windowStart}::timestamptz
                    + (${windowEnd}::timestamptz - ${windowStart}::timestamptz)
                        * ((ledger_index - ${seedStart})::double precision
                            / ${upperLedgerIndex - seedStart}) as close_time
            from generate_series(
                ${seedStart}::bigint,
                ${upperLedgerIndex - 1}::bigint
            ) generated(ledger_index)
        )
        insert into public.ledger_branch (
            ledger_index, ledger_hash, close_time, txn_count, first_corroborated_at
        )
        select ledger_index, upper(lpad(to_hex(ledger_index), 64, '0')), close_time, 0, close_time
        from candidates
        on conflict (ledger_index, ledger_hash) do nothing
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
        readonly signingTime?: string;
        readonly arrivalTime: string;
    },
): Promise<void> {
    await ensureValidationPartition(db, args.ledgerIndex);
    await db.insert(validation).values({
        validatorMasterKey: args.masterKey,
        ledgerIndex: args.ledgerIndex,
        ledgerHash: canonicalLedgerHash(args.ledgerHash),
        status: args.status,
        signingTime: args.signingTime === undefined ? null : new Date(args.signingTime),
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
    opts: {
        readonly hotWindowLedgers: number;
        readonly configuredPublisherMasterKeys?: readonly PublisherMasterPublicKey[];
    },
): ReturnType<typeof runValidationCompactionRepository> {
    await fillLedgerFixtureGapsAtExcludedFrontier(db);
    return runValidationCompactionRepository(db, {
        hotWindowLedgers: opts.hotWindowLedgers,
        configuredPublisherMasterKeys: opts.configuredPublisherMasterKeys ?? [PUBLISHER_A],
    });
}

// H-02 examples intentionally name only the ledgers relevant to classification. H-03 requires the
// corroborated index range itself to be complete, so fill unnamed indexes at the excluded upper frontier:
// they prove continuity without adding rollup opportunities to the hours under assertion.
async function fillLedgerFixtureGapsAtExcludedFrontier(db: Db): Promise<void> {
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
            from public.ledger_branch l
            where l.ledger_index >= ${oldestStart} and l.ledger_index < ${oldestEnd}
        ) anchor
    `);
    const lowerRow = lowerResult.rows[0];
    if (typeof lowerRow !== 'object' || lowerRow === null || !('ledger_index' in lowerRow)) return;
    if (typeof lowerRow.ledger_index !== 'number') return;

    const frontierResult = await db.execute(sql`
        with ledger_index_time as (
            select ledger_index, min(close_time) as close_time
            from public.ledger_branch
            where ledger_index >= ${lowerRow.ledger_index}
            group by ledger_index
        )
        select coalesce(
            min(close_time) filter (where ledger_index >= ${activeStart}),
            max(close_time) + interval '1 hour'
        ) as close_time
        from ledger_index_time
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
        insert into public.ledger_branch (
            ledger_index, ledger_hash, close_time, txn_count, first_corroborated_at
        )
        select candidate, upper(lpad(to_hex(candidate), 64, '0')), ${frontierCloseTime}, 0, ${frontierCloseTime}
        from generate_series(${lowerRow.ledger_index}::bigint, ${activeStart - 1}::bigint) candidate
        on conflict (ledger_index, ledger_hash) do nothing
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

    it('records a miss and retires raw history when a validation sample is absent', async () => {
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

        // At persistence, a dropped sample is indistinguishable from a validator miss. It may affect the
        // metric, but it must not withhold compaction or partition retirement indefinitely.
        const result = await runValidationCompaction(db, { hotWindowLedgers: 0 });

        expect(result.kind).toBe('complete');
        expect(result.hoursRecomputed).toBe(1);
        expect(result.partitionsDropped).toBe(1);
        expect(await partitionNames(db)).not.toContain('validation_p0');
        expect(await hourlyRows(db)).toEqual([
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                opportunityCount: 1,
                signedInWindow: 0,
                fullInWindowObserved: 0,
                lateFullOnly: 0,
                partialOnly: 0,
                confirmedFullObserved: 0,
                unconfirmedFullObserved: 0,
                validationObserved: 0,
            }),
        ]);
    });

    it('preserves non-UNL and NegativeUNL-observed evidence with zero expected counters', async () => {
        const db = h.db;
        const validators = ['VAL_LATE', 'VAL_PARTIAL', 'VAL_OTHER_BRANCH', 'VAL_DISABLED'];
        await Promise.all(validators.map((masterKey) => seedValidator(db, masterKey)));
        await seedDefaultUnl(db, ['VAL_DISABLED']);
        await db.insert(negativeUnl).values({ validatorMasterKey: 'VAL_DISABLED', disabledFromIndex: 100 });
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 512, '2026-03-01T02:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 512);

        await seedValidation(db, {
            masterKey: 'VAL_LATE',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:09.000Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_PARTIAL',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'partial',
            arrivalTime: '2026-03-01T01:00:01.000Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_OTHER_BRANCH',
            ledgerIndex: 100,
            ledgerHash: 'other100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:01.000Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_DISABLED',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });

        await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        const rows = await hourlyRows(db);
        expect(findHour(rows, 'VAL_LATE', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 0,
            signedInWindow: 0,
            fullInWindowObserved: 0,
            lateFullOnly: 1,
            confirmedFullObserved: 1,
            validationObserved: 1,
            arrLt30s: 1,
        });
        expect(findHour(rows, 'VAL_PARTIAL', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 0,
            signedInWindow: 0,
            partialOnly: 1,
            confirmedFullObserved: 0,
            unconfirmedFullObserved: 0,
            validationObserved: 1,
        });
        expect(findHour(rows, 'VAL_OTHER_BRANCH', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 0,
            signedInWindow: 0,
            fullInWindowObserved: 0,
            lateFullOnly: 0,
            confirmedFullObserved: 0,
            unconfirmedFullObserved: 1,
            validationObserved: 1,
        });
        expect(findHour(rows, 'VAL_DISABLED', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 0,
            signedInWindow: 0,
            fullInWindowObserved: 1,
            confirmedFullObserved: 1,
            validationObserved: 1,
        });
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

    it('excludes validation-bearing indexes without ledger branches and continues retention', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await seedLedgerRange(db, 100, 512, new Date('2026-03-01T01:00:00.000Z'));
        await db.delete(ledgerBranch).where(eq(ledgerBranch.ledgerIndex, 200));
        await seedLedger(db, 512, '2026-03-01T03:00:00.000Z', 'h512');
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 200,
            ledgerHash: 'h200',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });
        await ensureValidationPartition(db, 512);

        const result = await runValidationCompactionRepository(db, {
            hotWindowLedgers: 0,
            configuredPublisherMasterKeys: [PUBLISHER_A],
        });

        expect(result.kind).toBe('complete');
        expect(result.excludedMissingLedgerIndexCount).toBe(1);
        expect(result.excludedMissingLedgerFirstIndex).toBe(200);
        expect(result.excludedMissingLedgerLastIndex).toBe(200);
        expect(result.partitionsDropped).toBe(1);
        expect(await partitionNames(db)).not.toContain('validation_p0');
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 512 }),
        ]);
    });

    it('retires unanchored validations as diagnosed sparse history', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });
        await ensureValidationPartition(db, 512);
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');

        const result = await runValidationCompactionRepository(db, {
            hotWindowLedgers: 0,
            configuredPublisherMasterKeys: [PUBLISHER_A],
        });

        expect(result.kind).toBe('complete');
        expect(result.excludedMissingLedgerIndexCount).toBe(1);
        expect(result.partitionsDropped).toBe(1);
        expect(await partitionNames(db)).not.toContain('validation_p0');
        expect(await db.select().from(validation)).toHaveLength(0);
    });

    it('retires a sparse covered hour containing no ledger indexes after the raw floor advances', async () => {
        const db = h.db;
        await seedDefaultUnl(db, []);
        await db.update(validationRetentionState).set({ rawFloorLedgerIndex: 512 });
        await seedLedger(db, 600, '2026-03-01T01:30:00.000Z', 'h600');
        await seedLedger(db, 1536, '2026-03-01T03:00:00.000Z', 'h1536');
        await ensureValidationPartition(db, 600);
        await ensureValidationPartition(db, 1536);

        const result = await runValidationCompactionRepository(db, {
            hotWindowLedgers: 0,
            configuredPublisherMasterKeys: [PUBLISHER_A],
        });

        expect(result).toMatchObject({
            kind: 'complete',
            hoursRecomputed: 0,
            daysRecomputed: 0,
            partitionsDropped: 1,
            excludedInitialUnlLedgerIndexCount: 0,
            excludedInternalUnlLedgerIndexCount: 0,
        });
        expect(await partitionNames(db)).not.toContain('validation_p512');
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 1024 }),
        ]);
    });

    it('retires unanchored history and later indexes with no eligible UNL', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await ensureValidationPartition(db, 600);
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z', 'h1024');
        await ensureValidationPartition(db, 1024);

        const result = await runValidationCompactionRepository(db, {
            hotWindowLedgers: 0,
            configuredPublisherMasterKeys: [PUBLISHER_A],
        });

        expect(result).toMatchObject({
            kind: 'complete',
            partitionsDropped: 2,
            excludedMissingLedgerIndexCount: 1,
            excludedInitialUnlLedgerIndexCount: 1,
        });
        const names = await partitionNames(db);
        expect(names).not.toContain('validation_p0');
        expect(names).not.toContain('validation_p512');
    });

    it('takes its compaction snapshot after a waiting shared writer commits', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await seedLedgerRange(db, 100, 1536, new Date('2026-03-01T03:00:00.000Z'));
        await db
            .update(ledgerBranch)
            .set({
                ledgerHash: canonicalLedgerHash('h100'),
                closeTime: new Date('2026-03-01T01:00:00.000Z'),
            })
            .where(eq(ledgerBranch.ledgerIndex, 100));
        await Promise.all([100, 512, 1024, 1536].map((index) => ensureValidationPartition(db, index)));

        const writerReady = createGate();
        const releaseWriter = createGate();
        const writer = db.transaction(async (tx) => {
            await acquireValidationRetentionSharedLock(tx);
            expect(await loadOrInitializeValidationRawFloor(tx)).toBe(0);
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

        const compaction = runValidationCompactionRepository(db, {
            hotWindowLedgers: 512,
            configuredPublisherMasterKeys: [PUBLISHER_A],
        });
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
        await seedLedgerRange(db, 100, 1536, new Date('2026-03-01T01:00:00.000Z'));
        await Promise.all([100, 512, 1024, 1536].map((index) => ensureValidationPartition(db, index)));
        await db.execute(sql`alter table public.validation_p0 rename to ${sql.identifier(unusualName)}`);
        const confirmedPartitions = new Set(await partitionNames(db));

        const result = await runValidationCompactionRepository(db, {
            hotWindowLedgers: 512,
            configuredPublisherMasterKeys: [PUBLISHER_A],
            confirmedPartitions,
        });
        const validatorTable = await db.execute(sql`select to_regclass('public.validator') is not null as present`);

        expect(result).toMatchObject({ kind: 'complete', partitionsDropped: 1 });
        expect(await partitionNames(db)).not.toContain(unusualName);
        expect(confirmedPartitions.has(unusualName)).toBe(false);
        expect(validatorTable.rows).toEqual([expect.objectContaining({ present: true })]);
    });

    it('unions validators across publishers and deduplicates validators listed by both', async () => {
        const db = h.db;
        await Promise.all(
            ['VAL_A', 'VAL_B', 'VAL_C', 'VAL_UNCONFIGURED'].map((masterKey) => seedValidator(db, masterKey)),
        );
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
        await seedUnl(db, {
            publisherId: PUBLISHER_UNCONFIGURED,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_UNCONFIGURED'],
        });
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 512, '2026-03-01T02:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 100);
        await ensureValidationPartition(db, 512);

        const result = await runValidationCompaction(db, {
            hotWindowLedgers: 4096,
            configuredPublisherMasterKeys: [PUBLISHER_A, PUBLISHER_B],
        });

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

    it('deduplicates deliveries and matching fork hashes into one confirmed ledger and lowest arrival bucket', async () => {
        const db = h.db;
        await Promise.all(
            ['VAL_BRANCH', 'VAL_BOTH', 'VAL_UNCONFIRMED'].map((masterKey) => seedValidator(db, masterKey)),
        );
        await seedDefaultUnl(db, ['VAL_BRANCH', 'VAL_BOTH', 'VAL_UNCONFIRMED']);
        // Lower-frontier anchor sits just before the covered hour and is therefore not an opportunity.
        await seedLedger(db, 99, '2026-03-01T00:59:59.000Z', 'h99');
        // Insert the later branch first. The opportunity still belongs to the earliest branch's hour,
        // while each validation latency is measured from its own matching branch close.
        await seedLedger(db, 100, '2026-03-01T02:00:10.000Z', 'fork100');
        await seedLedger(db, 100, '2026-03-01T01:59:59.000Z', 'h100');
        await seedLedger(db, 512, '2026-03-01T03:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 512);

        await seedValidation(db, {
            masterKey: 'VAL_BRANCH',
            ledgerIndex: 100,
            ledgerHash: 'fork100',
            status: 'full',
            arrivalTime: '2026-03-01T02:00:17.000Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_BOTH',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T02:00:02.000Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_BOTH',
            ledgerIndex: 100,
            ledgerHash: 'fork100',
            status: 'full',
            arrivalTime: '2026-03-01T02:00:10.300Z',
        });
        await insertValidations(db, [
            {
                validatorMasterKey: 'VAL_BOTH',
                ledgerIndex: 100,
                ledgerHash: 'fork100',
                status: 'full',
                arrivalTime: new Date('2026-03-01T02:00:10.300Z'),
            },
        ]);
        await seedValidation(db, {
            masterKey: 'VAL_UNCONFIRMED',
            ledgerIndex: 100,
            ledgerHash: 'other100',
            status: 'full',
            arrivalTime: '2026-03-01T02:00:01.000Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_UNCONFIRMED',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'partial',
            arrivalTime: '2026-03-01T02:00:01.500Z',
        });

        await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        const rows = await hourlyRows(db);
        expect(findHour(rows, 'VAL_BRANCH', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 1,
            signedInWindow: 1,
            fullInWindowObserved: 1,
            confirmedFullObserved: 1,
            unconfirmedFullObserved: 0,
            validationObserved: 1,
            arrLt8s: 1,
        });
        expect(findHour(rows, 'VAL_BOTH', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 1,
            signedInWindow: 1,
            fullInWindowObserved: 1,
            confirmedFullObserved: 1,
            validationObserved: 1,
            arrLt500ms: 1,
        });
        expect(findHour(rows, 'VAL_UNCONFIRMED', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 1,
            signedInWindow: 0,
            fullInWindowObserved: 0,
            partialOnly: 0,
            confirmedFullObserved: 0,
            unconfirmedFullObserved: 1,
            validationObserved: 1,
        });
    });

    it('unions validators from the lists eligible at each corroborated branch close', async () => {
        const db = h.db;
        await Promise.all(['VAL_EARLY_BRANCH', 'VAL_LATE_BRANCH'].map((masterKey) => seedValidator(db, masterKey)));
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            effectiveTime: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-01T01:30:00.000Z',
            validators: ['VAL_EARLY_BRANCH'],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 2,
            acceptedAt: '2026-03-01T01:30:00.000Z',
            effectiveTime: '2026-03-01T01:30:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_LATE_BRANCH'],
        });
        await seedLedger(db, 99, '2026-03-01T00:59:59.000Z', 'h99');
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 100, '2026-03-01T02:00:00.000Z', 'fork100');
        await seedLedger(db, 512, '2026-03-01T03:00:00.000Z', 'h512');
        await Promise.all([100, 512].map((index) => ensureValidationPartition(db, index)));

        await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        const rows = await hourlyRows(db);
        expect(findHour(rows, 'VAL_EARLY_BRANCH', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 1,
            validationObserved: 0,
        });
        expect(findHour(rows, 'VAL_LATE_BRANCH', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 1,
            validationObserved: 0,
        });
    });

    it('excludes covered indexes and continues retention when no publisher has an eligible UNL', async () => {
        const db = h.db;
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z', 'h1024');
        await seedLedger(db, 1536, '2026-03-01T04:00:00.000Z', 'h1536');
        await Promise.all([100, 600, 1024, 1536].map((index) => ensureValidationPartition(db, index)));

        const result = await runValidationCompaction(db, { hotWindowLedgers: 512 });

        expect(result).toMatchObject({
            kind: 'complete',
            hoursRecomputed: 0,
            daysRecomputed: 0,
            partitionsDropped: 1,
            excludedInitialUnlLedgerIndexCount: 3,
            excludedInternalUnlLedgerIndexCount: 0,
        });
        expect(await partitionNames(db)).not.toContain('validation_p0');
        expect(await hourlyRows(db)).toHaveLength(0);
    });

    it('accepts one configured publisher and ignores an unconfigured publisher', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_A'],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_UNCONFIGURED,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: [],
        });
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z', 'h1024');
        await seedLedger(db, 1536, '2026-03-01T04:00:00.000Z', 'h1536');
        await Promise.all([100, 600, 1024, 1536].map((index) => ensureValidationPartition(db, index)));

        const result = await runValidationCompaction(db, {
            hotWindowLedgers: 512,
            configuredPublisherMasterKeys: [PUBLISHER_A, PUBLISHER_B],
        });

        expect(result).toMatchObject({
            kind: 'complete',
            partitionsDropped: 1,
            excludedInitialUnlLedgerIndexCount: 0,
            excludedInternalUnlLedgerIndexCount: 0,
        });
        expect(await partitionNames(db)).not.toContain('validation_p0');
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 1,
        });
    });

    it('continues when another configured publisher is expired or not yet effective', async () => {
        const db = h.db;
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: [],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_B,
            listSequence: 1,
            acceptedAt: '2026-02-28T00:00:00.000Z',
            expirationTime: '2026-03-01T00:30:00.000Z',
            validators: [],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_B,
            listSequence: 2,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            effectiveTime: '2026-03-01T05:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: [],
        });
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z', 'h1024');
        await seedLedger(db, 1536, '2026-03-01T04:00:00.000Z', 'h1536');
        await Promise.all([100, 600, 1024, 1536].map((index) => ensureValidationPartition(db, index)));

        const result = await runValidationCompaction(db, {
            hotWindowLedgers: 512,
            configuredPublisherMasterKeys: [PUBLISHER_A, PUBLISHER_B],
        });

        expect(result).toMatchObject({
            kind: 'complete',
            partitionsDropped: 1,
            excludedInitialUnlLedgerIndexCount: 0,
            excludedInternalUnlLedgerIndexCount: 0,
        });
        expect(await partitionNames(db)).not.toContain('validation_p0');
    });

    it('excludes only the leading prefix before any configured publisher has an eligible UNL', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T02:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_A'],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_B,
            listSequence: 1,
            acceptedAt: '2026-03-01T03:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_A'],
        });
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 100, '2026-03-01T01:00:05.000Z', 'fork100');
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z', 'h1024');
        await seedLedger(db, 1536, '2026-03-01T04:00:00.000Z', 'h1536');
        await Promise.all([100, 600, 1024, 1536].map((index) => ensureValidationPartition(db, index)));
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:01.000Z',
        });

        const result = await runValidationCompaction(db, {
            hotWindowLedgers: 512,
            configuredPublisherMasterKeys: [PUBLISHER_A, PUBLISHER_B],
        });

        expect(result.kind).toBe('complete');
        expect(result.excludedInitialUnlLedgerIndexCount).toBe(1);
        expect(result.excludedInitialUnlFirstIndex).toBe(100);
        expect(result.excludedInitialUnlLastIndex).toBe(100);
        expect(result.partitionsDropped).toBe(1);
        expect(await partitionNames(db)).not.toContain('validation_p0');
        const rows = await hourlyRows(db);
        expect(rows.some((row) => row.hourStart.getTime() === new Date('2026-03-01T01:00:00.000Z').getTime())).toBe(
            false,
        );
        expect(findHour(rows, 'VAL_A', '2026-03-01T02:00:00.000Z')).toMatchObject({ opportunityCount: 1 });
        expect(findHour(rows, 'VAL_A', '2026-03-01T03:00:00.000Z')).toMatchObject({ opportunityCount: 1 });
    });

    it('keeps later UNL gaps internal after earlier eligibility leaves the covered range', async () => {
        const db = h.db;
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-01T01:00:00.000Z',
            validators: [],
        });
        await db.update(validationRetentionState).set({ rawFloorLedgerIndex: 512 });
        await seedLedger(db, 550, '2026-03-01T00:30:00.000Z', 'h550');
        await seedLedger(db, 600, '2026-03-01T01:30:00.000Z', 'h600');
        await seedLedger(db, 700, '2026-03-01T02:30:00.000Z', 'h700');
        await seedLedger(db, 1536, '2026-03-01T04:00:00.000Z', 'h1536');
        await ensureValidationPartition(db, 550);
        await ensureValidationPartition(db, 1536);

        const result = await runValidationCompactionRepository(db, {
            hotWindowLedgers: 4096,
            configuredPublisherMasterKeys: [PUBLISHER_A],
        });

        expect(result).toMatchObject({
            kind: 'complete',
            excludedInitialUnlLedgerIndexCount: 0,
            excludedInternalUnlLedgerIndexCount: 2,
            excludedInternalUnlFirstIndex: 600,
            excludedInternalUnlLastIndex: 700,
        });
    });

    it('excludes an internal UNL gap and continues rollups and retention', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-01T02:30:00.000Z',
            validators: ['VAL_A'],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 2,
            acceptedAt: '2026-03-01T03:00:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_A'],
        });
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await seedLedger(db, 1024, '2026-03-01T02:45:00.000Z', 'h1024');
        await seedLedger(db, 1536, '2026-03-01T04:00:00.000Z', 'h1536');
        await Promise.all([100, 600, 1024, 1536].map((index) => ensureValidationPartition(db, index)));
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 1024,
            ledgerHash: 'h1024',
            status: 'full',
            arrivalTime: '2026-03-01T02:45:01.000Z',
        });

        const result = await runValidationCompaction(db, { hotWindowLedgers: 0 });

        expect(result).toMatchObject({
            kind: 'complete',
            partitionsDropped: 3,
            excludedInternalUnlLedgerIndexCount: 1,
            excludedInternalUnlFirstIndex: 1024,
            excludedInternalUnlLastIndex: 1024,
        });
        expect(await partitionNames(db)).not.toContain('validation_p1024');
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T02:00:00.000Z')).toMatchObject({
            opportunityCount: 1,
            validationObserved: 0,
        });
    });

    it('withholds compaction when no publisher master keys are configured', async () => {
        const db = h.db;
        await seedDefaultUnl(db, []);
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z', 'h1024');
        await seedLedger(db, 1536, '2026-03-01T04:00:00.000Z', 'h1536');
        await Promise.all([100, 600, 1024, 1536].map((index) => ensureValidationPartition(db, index)));

        const result = await runValidationCompaction(db, {
            hotWindowLedgers: 512,
            configuredPublisherMasterKeys: [],
        });

        expect(result).toMatchObject({ kind: 'unl_coverage_required', partitionsDropped: 0 });
        expect(await partitionNames(db)).toContain('validation_p0');
        expect(await hourlyRows(db)).toHaveLength(0);
    });

    it('uses the initial reason when a fork straddles configured publisher eligibility', async () => {
        const db = h.db;
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            effectiveTime: '2026-03-01T02:00:00.000Z',
            expirationTime: '2026-03-01T03:00:00.000Z',
            validators: [],
        });
        await seedLedger(db, 100, '2026-03-01T01:59:59.000Z', 'h100');
        await seedLedger(db, 100, '2026-03-01T02:00:00.000Z', 'fork100');
        await seedLedger(db, 512, '2026-03-01T03:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 100);
        await ensureValidationPartition(db, 512);

        const result = await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        expect(result).toMatchObject({
            kind: 'complete',
            excludedInitialUnlLedgerIndexCount: 1,
            excludedInitialUnlFirstIndex: 100,
            excludedInitialUnlLastIndex: 100,
            excludedInternalUnlLedgerIndexCount: 0,
        });
    });

    it('excludes an index when any corroborated branch has no eligible configured publisher', async () => {
        const db = h.db;
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-01T02:00:05.000Z',
            validators: [],
        });
        await seedLedger(db, 99, '2026-03-01T01:00:00.000Z', 'h99');
        await seedLedger(db, 100, '2026-03-01T02:00:00.000Z', 'h100');
        await seedLedger(db, 100, '2026-03-01T02:00:10.000Z', 'fork100');
        await seedLedger(db, 512, '2026-03-01T03:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 99);
        await ensureValidationPartition(db, 512);

        const result = await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        expect(result).toMatchObject({
            kind: 'complete',
            hoursRecomputed: 0,
            daysRecomputed: 0,
            partitionsDropped: 0,
            excludedInternalUnlLedgerIndexCount: 1,
            excludedInternalUnlFirstIndex: 100,
            excludedInternalUnlLastIndex: 100,
        });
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

    it('changes only expected counters when an observed validator moves out of and back into UNL', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_MOVING');
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            effectiveTime: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-01T01:30:00.000Z',
            validators: ['VAL_MOVING'],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 2,
            acceptedAt: '2026-03-01T01:30:00.000Z',
            effectiveTime: '2026-03-01T01:30:00.000Z',
            expirationTime: '2026-03-01T02:30:00.000Z',
            validators: [],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 3,
            acceptedAt: '2026-03-01T02:30:00.000Z',
            effectiveTime: '2026-03-01T02:30:00.000Z',
            expirationTime: '2026-03-02T00:00:00.000Z',
            validators: ['VAL_MOVING'],
        });
        for (const [ledgerIndex, hour] of [
            [100, '01'],
            [101, '02'],
            [102, '03'],
        ] as const) {
            await seedLedger(db, ledgerIndex, `2026-03-01T${hour}:00:00.000Z`, `h${ledgerIndex}`);
            await seedValidation(db, {
                masterKey: 'VAL_MOVING',
                ledgerIndex,
                ledgerHash: `h${ledgerIndex}`,
                status: 'full',
                arrivalTime: `2026-03-01T${hour}:00:00.300Z`,
            });
        }
        await seedLedger(db, 512, '2026-03-01T04:00:00.000Z', 'h512');
        await ensureValidationPartition(db, 512);

        await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        const rows = (await hourlyRows(db))
            .filter((row) => row.validatorMasterKey === 'VAL_MOVING')
            .sort((left, right) => left.hourStart.getTime() - right.hourStart.getTime());
        expect(rows).toHaveLength(3);
        expect(rows.map((row) => row.opportunityCount)).toEqual([1, 0, 1]);
        expect(rows.map((row) => row.signedInWindow)).toEqual([1, 0, 1]);
        expect(rows.map((row) => row.fullInWindowObserved)).toEqual([1, 1, 1]);
        expect(rows.map((row) => row.confirmedFullObserved)).toEqual([1, 1, 1]);
        expect(rows.map((row) => row.validationObserved)).toEqual([1, 1, 1]);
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
            fullInWindowObserved: 5,
            lateFullOnly: 1,
            partialOnly: 2,
            confirmedFullObserved: 6,
            unconfirmedFullObserved: 1,
            validationObserved: 8,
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
        // Moving VAL_A out of the configured UNL and VAL_B in changes only expected counters. VAL_B is now
        // the sole expected member (opportunity 2 over ledgers 100 and 101, no observed evidence). VAL_A
        // keeps an observed-only row: its two in-window full validations for 100 and 101 stay in the
        // all-validator counters even with zero opportunities, and the stale opportunity=2 row is replaced.
        const finalHourly = (await hourlyRows(db)).sort((left, right) =>
            left.validatorMasterKey.localeCompare(right.validatorMasterKey),
        );
        expect(finalHourly).toEqual([
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                opportunityCount: 0,
                signedInWindow: 0,
                fullInWindowObserved: 2,
                lateFullOnly: 0,
                partialOnly: 0,
                confirmedFullObserved: 2,
                unconfirmedFullObserved: 0,
                validationObserved: 2,
                arrLt500ms: 2,
                arrLt1s: 0,
                arrLt2s: 0,
                arrLt4s: 0,
                arrLt8s: 0,
                arrLt30s: 0,
                arrGte30s: 0,
            }),
            expect.objectContaining({
                validatorMasterKey: 'VAL_B',
                opportunityCount: 2,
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
            }),
        ]);
    });

    it('rebuilds a complete daily rollup as the column-wise sum of hourly rows', async () => {
        const db = h.db;
        const dayStart = new Date('2026-03-01T00:00:00.000Z');
        await seedValidator(db, 'VAL_A');
        await seedValidator(db, 'VAL_EXTERNAL');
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
            firstCorroboratedAt: new Date(dayStart.getTime() + hour * 3_600_000),
        }));
        await db.insert(ledgerBranch).values([
            ...closedLedgers,
            {
                ledgerIndex: 512,
                ledgerHash: canonicalLedgerHash('h512'),
                closeTime: new Date('2026-03-02T00:00:00.000Z'),
                txnCount: 0,
                firstCorroboratedAt: new Date('2026-03-02T00:00:00.000Z'),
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
        const firstClosedLedger = closedLedgers[0];
        if (firstClosedLedger === undefined) {
            throw new Error('daily rollup fixture requires at least one closed ledger');
        }
        await db.insert(validation).values({
            validatorMasterKey: 'VAL_EXTERNAL',
            ledgerIndex: firstClosedLedger.ledgerIndex,
            ledgerHash: firstClosedLedger.ledgerHash,
            status: 'full',
            arrivalTime: new Date(firstClosedLedger.closeTime.getTime() + 300),
        });

        const result = await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        expect(result.daysRecomputed).toBe(1);
        expect(await db.select().from(validationRollupDaily).orderBy(validationRollupDaily.validatorMasterKey)).toEqual(
            [
                expect.objectContaining({
                    validatorMasterKey: 'VAL_A',
                    dayStart,
                    opportunityCount: 24,
                    signedInWindow: 24,
                    fullInWindowObserved: 24,
                    lateFullOnly: 0,
                    partialOnly: 0,
                    confirmedFullObserved: 24,
                    unconfirmedFullObserved: 0,
                    validationObserved: 24,
                    arrLt500ms: 24,
                }),
                expect.objectContaining({
                    validatorMasterKey: 'VAL_EXTERNAL',
                    dayStart,
                    opportunityCount: 0,
                    signedInWindow: 0,
                    fullInWindowObserved: 1,
                    lateFullOnly: 0,
                    confirmedFullObserved: 1,
                    validationObserved: 1,
                    arrLt500ms: 1,
                }),
            ],
        );
        expect(findHour(await hourlyRows(db), 'VAL_EXTERNAL', '2026-03-01T00:00:00.000Z')).toMatchObject({
            opportunityCount: 0,
            signedInWindow: 0,
            fullInWindowObserved: 1,
            confirmedFullObserved: 1,
        });
    });

    it('accumulates sub-day windows and rebuilds an exact daily row after crossing midnight', async () => {
        const db = h.db;
        const dayStart = new Date('2026-03-01T00:00:00.000Z');
        const windowMillis = 4 * 60 * 60 * 1000;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);

        const seedWindow = async (windowIndex: number): Promise<void> => {
            const partitionStart = windowIndex * VALIDATION_PARTITION_LEDGERS;
            const windowStart = new Date(dayStart.getTime() + windowIndex * windowMillis);
            const windowEnd = new Date(windowStart.getTime() + windowMillis);
            await seedLedgerWindow(
                db,
                partitionStart,
                partitionStart + VALIDATION_PARTITION_LEDGERS,
                windowStart,
                windowEnd,
            );
            await ensureValidationPartition(db, partitionStart);
        };

        await seedWindow(0);
        await seedWindow(1);
        const daysRecomputed: number[] = [];
        for (let completedWindow = 0; completedWindow < 6; completedWindow += 1) {
            if (completedWindow > 0) {
                await seedWindow(completedWindow + 1);
            }
            const result = await runValidationCompaction(db, {
                hotWindowLedgers: completedWindow === 5 ? VALIDATION_PARTITION_LEDGERS : 0,
            });
            expect(result.kind).toBe('complete');
            expect(result.hoursRecomputed).toBe(4);
            daysRecomputed.push(result.daysRecomputed);
        }
        expect(daysRecomputed).toEqual([0, 0, 0, 0, 0, 1]);

        const dayEnd = new Date(dayStart.getTime() + 24 * 60 * 60 * 1000);
        const sealedHours = (await hourlyRows(db)).filter(
            (row) => row.hourStart.getTime() >= dayStart.getTime() && row.hourStart.getTime() < dayEnd.getTime(),
        );
        expect(sealedHours).toHaveLength(24);
        // Window 0 seeds indexes 1..511 because ledger index 0 is not a valid ledger, so six windows
        // contribute 6 * VALIDATION_PARTITION_LEDGERS - 1 opportunities.
        expect(sealedHours.reduce((total, row) => total + row.opportunityCount, 0)).toBe(
            6 * VALIDATION_PARTITION_LEDGERS - 1,
        );

        const sealedDay = await db.select().from(validationRollupDaily);
        expect(sealedDay).toEqual([
            {
                validatorMasterKey: 'VAL_A',
                dayStart,
                opportunityCount: 6 * VALIDATION_PARTITION_LEDGERS - 1,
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
            },
        ]);

        // Keep the final pre-midnight partition, add a later sub-day window, and rebuild the prior day.
        await seedWindow(7);
        const later = await runValidationCompaction(db, { hotWindowLedgers: VALIDATION_PARTITION_LEDGERS });
        expect(later).toMatchObject({ kind: 'complete', hoursRecomputed: 8, daysRecomputed: 1 });
        expect(await db.select().from(validationRollupDaily)).toEqual(sealedDay);

        const hourlyBeforeReplay = await hourlyRows(db);
        const replay = await runValidationCompaction(db, { hotWindowLedgers: VALIDATION_PARTITION_LEDGERS });
        expect(replay).toMatchObject({ kind: 'complete', hoursRecomputed: 8, daysRecomputed: 1 });
        expect(await hourlyRows(db)).toEqual(hourlyBeforeReplay);
        expect(await db.select().from(validationRollupDaily)).toEqual(sealedDay);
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
        // Validator A, hour 02:00: an in-window full, an unanchored full, and an unconfirmed full.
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
            fullInWindowObserved: 2,
            lateFullOnly: 0,
            partialOnly: 1,
            confirmedFullObserved: 2,
            unconfirmedFullObserved: 0,
            validationObserved: 3,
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
            fullInWindowObserved: 1,
            lateFullOnly: 0,
            partialOnly: 0,
            confirmedFullObserved: 1,
            unconfirmedFullObserved: 1,
            validationObserved: 2,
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
            fullInWindowObserved: 2,
            lateFullOnly: 0,
            partialOnly: 0,
            confirmedFullObserved: 2,
            unconfirmedFullObserved: 0,
            validationObserved: 2,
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

    it('preserves the observer first partial hour until raw retention drops a partition', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await seedLedger(db, 600, '2026-03-01T01:30:00.000Z', 'h600');
        await seedLedger(db, 1024, '2026-03-01T01:45:00.000Z', 'h1024');
        await ensureValidationPartition(db, 1024);
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 600,
            ledgerHash: 'h600',
            status: 'full',
            arrivalTime: '2026-03-01T01:30:00.300Z',
        });

        await runValidationCompaction(db, { hotWindowLedgers: 4096 });
        await seedLedger(db, 1536, '2026-03-01T03:00:00.000Z', 'h1536');
        await ensureValidationPartition(db, 1536);
        await runValidationCompaction(db, { hotWindowLedgers: 4096 });

        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')).toMatchObject({
            signedInWindow: 1,
            fullInWindowObserved: 1,
        });
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 0 }),
        ]);
        expect(await partitionNames(db)).toContain('validation_p512');
    });

    it('seals the observer first partial UTC day after the upper frontier crosses midnight', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        // Three hours of 2026-03-01 in the complete partition p0.
        await seedLedger(db, 100, '2026-03-01T10:00:00.000Z', 'h100');
        await seedLedger(db, 101, '2026-03-01T11:00:00.000Z', 'h101');
        await seedLedger(db, 102, '2026-03-01T12:00:00.000Z', 'h102');
        // Active p1 crosses midnight, sealing the observer-relative part of 2026-03-01 but not 2026-03-02.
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
        expect(await db.select().from(validationRollupDaily)).toEqual([
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                dayStart: new Date('2026-03-01T00:00:00.000Z'),
                opportunityCount: 3,
                signedInWindow: 3,
                fullInWindowObserved: 3,
                confirmedFullObserved: 3,
                validationObserved: 3,
                arrLt500ms: 3,
            }),
        ]);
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

        // W = 512 keeps 2 complete partitions. Partitions p0, p1, and p2 are complete (p3 active), so the oldest
        // partition (p0) drops.
        const result = await runValidationCompaction(db, { hotWindowLedgers: 512 });
        expect(result.partitionsDropped).toBe(1);
        expect(result.partitionsSkippedOnLock).toBe(0);

        const names = await partitionNames(db);
        expect(names).not.toContain('validation_p0');
        expect(names).toEqual(expect.arrayContaining(['validation_p512', 'validation_p1024', 'validation_p1536']));

        // The straddling hour rolled up before p0 dropped. The raw row for index 500 is now gone.
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedInWindow).toBe(2);
        const survivingRaw = await db.select().from(validation).where(eq(validation.ledgerIndex, 520));
        expect(survivingRaw).toHaveLength(1);

        // A second run cannot recompute hour 01:00 (now below the lower frontier), so its frozen row holds
        // at 2 even though a recompute over surviving raw would see only index 520.
        await runValidationCompaction(db, { hotWindowLedgers: 512 });
        expect(findHour(await hourlyRows(db), 'VAL_A', '2026-03-01T01:00:00.000Z')?.signedInWindow).toBe(2);
    });

    it('archives every validation at a forked index before dropping its raw partition', async () => {
        const db = h.db;
        await Promise.all(['VAL_A', 'VAL_B'].map((masterKey) => seedValidator(db, masterKey)));
        await seedDefaultUnl(db, ['VAL_A', 'VAL_B']);
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 100, '2026-03-01T01:00:01.000Z', 'fork100');
        await seedLedger(db, 101, '2026-03-01T01:01:00.000Z', 'h101');
        await seedLedger(db, 600, '2026-03-01T02:00:00.000Z', 'h600');
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z', 'h1024');
        await seedLedger(db, 1536, '2026-03-01T05:00:00.000Z', 'h1536');
        await Promise.all([100, 600, 1024, 1536].map((index) => ensureValidationPartition(db, index)));

        await db.insert(ledgerForkValidation).values({
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: canonicalLedgerHash('h100'),
            status: 'partial',
            signingTime: new Date('2026-03-01T00:59:58.000Z'),
            arrivalTime: new Date('2026-03-01T01:00:00.100Z'),
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'h100',
            status: 'full',
            signingTime: '2026-03-01T00:59:59.000Z',
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'fork100',
            status: 'partial',
            arrivalTime: '2026-03-01T01:00:01.500Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_B',
            ledgerIndex: 100,
            ledgerHash: 'unconfirmed100',
            status: 'full',
            arrivalTime: '2026-03-01T01:00:02.000Z',
        });
        await seedValidation(db, {
            masterKey: 'VAL_B',
            ledgerIndex: 101,
            ledgerHash: 'h101',
            status: 'full',
            arrivalTime: '2026-03-01T01:01:00.300Z',
        });

        const result = await runValidationCompaction(db, { hotWindowLedgers: 512 });

        expect(result).toMatchObject({ kind: 'complete', partitionsDropped: 1 });
        expect(await partitionNames(db)).not.toContain('validation_p0');
        expect(
            (await db.select().from(ledgerForkValidation)).map((row) => ({
                validatorMasterKey: row.validatorMasterKey,
                ledgerIndex: row.ledgerIndex,
                ledgerHash: row.ledgerHash,
                status: row.status,
                signingTime: row.signingTime,
                arrivalTime: row.arrivalTime,
            })),
        ).toEqual(
            expect.arrayContaining([
                {
                    validatorMasterKey: 'VAL_A',
                    ledgerIndex: 100,
                    ledgerHash: canonicalLedgerHash('h100'),
                    status: 'full',
                    signingTime: new Date('2026-03-01T00:59:59.000Z'),
                    arrivalTime: new Date('2026-03-01T01:00:00.300Z'),
                },
                expect.objectContaining({
                    validatorMasterKey: 'VAL_A',
                    ledgerIndex: 100,
                    ledgerHash: canonicalLedgerHash('fork100'),
                    status: 'partial',
                }),
                expect.objectContaining({
                    validatorMasterKey: 'VAL_B',
                    ledgerIndex: 100,
                    ledgerHash: canonicalLedgerHash('unconfirmed100'),
                    status: 'full',
                }),
            ]),
        );
        expect(await db.select().from(ledgerForkValidation)).toHaveLength(3);
    });

    it('skips a partition drop that cannot take its lock, then drops it on the next run', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await seedLedger(db, 100, '2026-03-01T01:00:00.000Z', 'h100');
        await seedLedger(db, 100, '2026-03-01T01:00:01.000Z', 'fork100');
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
        const blockerDb = drizzle(client);
        await client.query('begin');
        await blockerDb.select({ count: sql<number>`count(*)` }).from(validation);

        try {
            const skipped = await runValidationCompaction(db, { hotWindowLedgers: 512 });
            expect(skipped.partitionsSkippedOnLock).toBe(1);
            expect(skipped.partitionsDropped).toBe(0);
            expect(await partitionNames(db)).toContain('validation_p0');
            expect(await db.select().from(validationRetentionState)).toEqual([
                expect.objectContaining({ rawFloorLedgerIndex: 0 }),
            ]);
            expect(await db.select().from(ledgerForkValidation)).toHaveLength(0);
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
        expect(await db.select().from(ledgerForkValidation)).toEqual([
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                ledgerIndex: 100,
                ledgerHash: canonicalLedgerHash('h100'),
                status: 'full',
            }),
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
        expect(result).toMatchObject({
            kind: 'complete',
            hoursRecomputed: 0,
            daysRecomputed: 0,
            partitionsDropped: 0,
            partitionsSkippedOnLock: 0,
        });

        // Raw is untouched: nothing was rolled up or dropped.
        expect(await db.select().from(validation)).toHaveLength(1);
        expect(await hourlyRows(db)).toHaveLength(0);
    });
});
