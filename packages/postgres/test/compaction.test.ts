import { createHash } from 'node:crypto';
import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import { Result, parsePublisherMasterPublicKey, type PublisherMasterPublicKey } from '@vhs-plus/domain';
import { eq, sql } from 'drizzle-orm';
import { drizzle } from 'drizzle-orm/node-postgres';
import pg from 'pg';
import { runValidationCompaction, type ValidationCompactionStep } from '../src/repositories/compaction/validation.ts';
import { buildValidationPartitionContributionQuery } from '../src/repositories/compaction/validation-hourly-rollups.ts';
import {
    countClassifiableValidationPartitions,
    countValidationRetirementCandidates,
    retireValidationPartition,
    selectOldestClassifiableValidationPartition,
    selectOldestValidationRetirementCandidate,
    type ValidationPartition,
} from '../src/repositories/compaction/validation-partitions.ts';
import { insertValidations } from '../src/repositories/validators.ts';
import {
    acquireValidationRetentionExclusiveLock,
    acquireValidationRetentionSharedLock,
} from '../src/repositories/validation-retention.ts';
import type { Db } from '../src/db.ts';
import * as schema from '../src/schema/index.ts';
import {
    equivocationEvidence,
    ledgerBranch,
    ledgerForkValidation,
    negativeUnl,
    publisher,
    publisherManifest,
    unlList,
    unlListEntry,
    validation,
    validationPartitionRollupHourly,
    validationRetentionState,
    validationRollupDaily,
    validationRollupHourly,
    validator,
} from '../src/schema/index.ts';
import {
    describeDb,
    dropAllValidationPartitions,
    ensureValidationPartition,
    startTestDb,
    truncateAll,
    type TestDb,
} from './support/pg.ts';

function publisherMasterPublicKey(value: string): PublisherMasterPublicKey {
    const result = parsePublisherMasterPublicKey(value);
    if (Result.isError(result)) throw result.error;
    return result.value;
}

const PUBLISHER_A = publisherMasterPublicKey(`ED${'A'.repeat(64)}`);
const PUBLISHER_B = publisherMasterPublicKey(`ED${'B'.repeat(64)}`);
// A reviewed local guardrail for the bounded archive plus partition retirement transaction.
const EQUIVOCATION_RETIREMENT_BUDGET_MS = 5_000;

function canonicalLedgerHash(value: string): string {
    if (/^[0-9A-F]{64}$/.test(value)) return value;
    return createHash('sha256').update(value).digest('hex').toUpperCase();
}

async function seedValidator(db: Db, masterKey: string): Promise<void> {
    await db
        .insert(validator)
        .values({ masterKey, firstSeen: new Date('2026-01-01T00:00:00.000Z') })
        .onConflictDoNothing();
}

async function seedLedger(db: Db, ledgerIndex: number, closeTime: string, hash = `h${ledgerIndex}`): Promise<void> {
    await db.insert(ledgerBranch).values({
        ledgerIndex,
        ledgerHash: canonicalLedgerHash(hash),
        closeTime: new Date(closeTime),
        txnCount: 0,
        firstCorroboratedAt: new Date(closeTime),
    });
}

async function seedValidation(
    db: Db,
    args: {
        readonly validatorMasterKey: string;
        readonly ledgerIndex: number;
        readonly ledgerHash?: string;
        readonly status?: 'full' | 'partial';
        readonly signingTime?: string;
        readonly arrivalTime: string;
    },
): Promise<void> {
    await ensureValidationPartition(db, args.ledgerIndex);
    await db.insert(validation).values({
        validatorMasterKey: args.validatorMasterKey,
        ledgerIndex: args.ledgerIndex,
        ledgerHash: canonicalLedgerHash(args.ledgerHash ?? `h${args.ledgerIndex}`),
        status: args.status ?? 'full',
        signingTime: args.signingTime === undefined ? null : new Date(args.signingTime),
        arrivalTime: new Date(args.arrivalTime),
    });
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

async function ensurePartitionStarts(db: Db, starts: readonly number[]): Promise<void> {
    for (const start of starts) await ensureValidationPartition(db, start);
}

async function partitionStarts(db: Db): Promise<number[]> {
    const result = await db.execute(sql`
        select (regexp_match(pg_get_expr(child.relpartbound, child.oid), 'FROM \\(''?([0-9]+)''?\\)'))[1]::int
            as partition_start
        from pg_inherits inheritance
        join pg_class child on child.oid = inheritance.inhrelid
        join pg_class parent on parent.oid = inheritance.inhparent
        join pg_namespace namespace on namespace.oid = parent.relnamespace
        where namespace.nspname = 'public' and parent.relname = 'validation'
        order by partition_start
    `);
    return (result.rows as unknown as ReadonlyArray<{ partition_start: number }>).map((row) => row.partition_start);
}

function compactionOpts(configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[] = [PUBLISHER_A]) {
    return { hotWindowLedgers: 1024, configuredPublisherMasterKeys };
}

function progressed(step: ValidationCompactionStep) {
    if (step.kind !== 'progressed') throw new Error(`expected progressed step, received ${step.kind}`);
    return step;
}

function zeroRollup(validatorMasterKey: string, hourStart: Date) {
    return {
        validatorMasterKey,
        hourStart,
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
}

async function waitForAdvisoryWaiter(db: Db): Promise<void> {
    for (let attempt = 0; attempt < 100; attempt += 1) {
        const result = await db.execute(sql`
            select exists (
                select 1 from pg_locks where locktype = 'advisory' and granted = false
            ) as waiting
        `);
        if (result.rows[0]?.waiting === true) return;
        await new Promise((resolve) => setTimeout(resolve, 10));
    }
    throw new Error('timed out waiting for validation advisory lock contention');
}

function collectRelationNames(value: unknown, names = new Set<string>()): Set<string> {
    if (Array.isArray(value)) {
        for (const child of value) collectRelationNames(child, names);
        return names;
    }
    if (typeof value !== 'object' || value === null) return names;
    for (const [key, child] of Object.entries(value)) {
        if (key === 'Relation Name' && typeof child === 'string') names.add(child);
        collectRelationNames(child, names);
    }
    return names;
}

describeDb('bounded validation compaction', () => {
    let h: TestDb;

    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);

    afterEach(async () => {
        await h.db.delete(equivocationEvidence);
        await truncateAll(h.db);
        await dropAllValidationPartitions(h.db);
    }, 30_000);

    afterAll(async () => {
        await h.stop();
    });

    it('keeps the ahead-slack partition outside the classified prefix', () => {
        const partitions: ValidationPartition[] = [0, 512, 1024, 1536, 2048].map((start) => ({
            name: `validation_p${start}`,
            start,
            end: start + 512,
        }));

        // With W/P = 2, an ahead validation can create p2048 while the actual trailing stream window
        // still reaches p512. Keeping three complete partitions plus active selects p0, not p512.
        expect(selectOldestClassifiableValidationPartition(partitions, 1024, 0)?.start).toBe(0);
        expect(selectOldestClassifiableValidationPartition(partitions, 1024, 512)).toBeNull();

        const retirementBacklog = [...partitions, { name: 'validation_p2560', start: 2560, end: 3072 }];
        expect(selectOldestValidationRetirementCandidate(retirementBacklog, 1024, 0)).toBeNull();
        expect(selectOldestValidationRetirementCandidate(retirementBacklog, 1024, 512)?.start).toBe(0);
        expect(countClassifiableValidationPartitions(retirementBacklog, 1024, 0)).toBe(2);
        expect(countValidationRetirementCandidates(retirementBacklog, 1024, 512)).toBe(1);
    });

    it('classifies one partition per step, preserves partition/hour geometry, and mixes publisher snapshots', async () => {
        const db = h.db;
        await Promise.all(['VAL_A', 'VAL_B'].map((key) => seedValidator(db, key)));
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-01-01T00:00:00.000Z',
            expirationTime: '2027-01-01T00:00:00.000Z',
            validators: ['VAL_A'],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_B,
            listSequence: 1,
            acceptedAt: '2026-01-01T00:00:00.000Z',
            expirationTime: '2027-01-01T00:00:00.000Z',
            validators: ['VAL_B'],
        });
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);
        await seedLedger(db, 500, '2026-03-01T01:10:00.000Z');
        await seedLedger(db, 501, '2026-03-01T02:10:00.000Z');
        await seedLedger(db, 520, '2026-03-01T01:40:00.000Z');
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z');
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 500,
            arrivalTime: '2026-03-01T01:10:00.300Z',
        });

        const first = progressed(await runValidationCompaction(db, compactionOpts([PUBLISHER_A])));
        expect(first).toMatchObject({
            classification: {
                kind: 'classified',
                range: { start: 0, endExclusive: 512 },
                contributions: {
                    rowCount: 2,
                    distinctValidatorCount: 1,
                    hourStart: new Date('2026-03-01T01:00:00.000Z'),
                    hourEndExclusive: new Date('2026-03-01T03:00:00.000Z'),
                },
            },
            finalization: { kind: 'none' },
            retirement: { kind: 'none' },
            backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 0 },
        });
        expect(
            await db.select().from(validationPartitionRollupHourly).orderBy(validationPartitionRollupHourly.hourStart),
        ).toEqual([
            expect.objectContaining({
                partitionStart: 0,
                validatorMasterKey: 'VAL_A',
                hourStart: new Date('2026-03-01T01:00:00.000Z'),
                opportunityCount: 1,
            }),
            expect.objectContaining({
                partitionStart: 0,
                validatorMasterKey: 'VAL_A',
                hourStart: new Date('2026-03-01T02:00:00.000Z'),
                opportunityCount: 1,
            }),
        ]);
        expect(await db.select().from(validationRollupHourly)).toHaveLength(0);

        await ensureValidationPartition(db, 2560);
        const second = progressed(await runValidationCompaction(db, compactionOpts([PUBLISHER_B])));
        expect(second).toMatchObject({
            classification: {
                kind: 'classified',
                range: { start: 512, endExclusive: 1024 },
                contributions: {
                    rowCount: 1,
                    distinctValidatorCount: 1,
                    hourStart: new Date('2026-03-01T01:00:00.000Z'),
                    hourEndExclusive: new Date('2026-03-01T02:00:00.000Z'),
                },
            },
            finalization: {
                kind: 'finalized',
                range: {
                    hourStart: new Date('2026-03-01T01:00:00.000Z'),
                    hourEndExclusive: new Date('2026-03-01T03:00:00.000Z'),
                },
                hourCount: 2,
                rollups: { rowCount: 3, distinctValidatorCount: 2 },
            },
            retirement: { kind: 'retired', range: { start: 0, endExclusive: 512 } },
            backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 0 },
        });
        expect(second.classification).not.toEqual(first.classification);
        expect(await db.select().from(validationPartitionRollupHourly)).toHaveLength(0);

        const rows = await db
            .select()
            .from(validationRollupHourly)
            .orderBy(validationRollupHourly.validatorMasterKey, validationRollupHourly.hourStart);
        expect(rows).toEqual([
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                hourStart: new Date('2026-03-01T01:00:00.000Z'),
                opportunityCount: 1,
                signedInWindow: 1,
            }),
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                hourStart: new Date('2026-03-01T02:00:00.000Z'),
                opportunityCount: 1,
            }),
            expect.objectContaining({
                validatorMasterKey: 'VAL_B',
                hourStart: new Date('2026-03-01T01:00:00.000Z'),
                opportunityCount: 1,
            }),
        ]);
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({
                rawFloorLedgerIndex: 512,
                classifiedFloorLedgerIndex: 1024,
                nextRollupHourStart: new Date('2026-03-01T03:00:00.000Z'),
            }),
        ]);
    });

    it('reports zero contributions with null hour bounds and exact empty finalization output', async () => {
        const db = h.db;
        await seedDefaultUnl(db, []);
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);
        await seedLedger(db, 100, '2026-03-01T01:10:00.000Z');
        await seedLedger(db, 512, '2026-03-01T03:00:00.000Z');

        expect(progressed(await runValidationCompaction(db, compactionOpts()))).toMatchObject({
            classification: {
                kind: 'classified',
                range: { start: 0, endExclusive: 512 },
                contributions: {
                    rowCount: 0,
                    distinctValidatorCount: 0,
                    hourStart: null,
                    hourEndExclusive: null,
                },
            },
            finalization: {
                kind: 'finalized',
                range: {
                    hourStart: new Date('2026-03-01T01:00:00.000Z'),
                    hourEndExclusive: new Date('2026-03-01T03:00:00.000Z'),
                },
                hourCount: 2,
                rollups: { rowCount: 0, distinctValidatorCount: 0 },
            },
            retirement: { kind: 'none' },
            backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 0 },
        });
        expect(await db.select().from(validationRollupHourly)).toHaveLength(0);
    });

    it('uses exact partition bounds in the production contribution plan and prunes unrelated children', async () => {
        const db = h.db;
        const starts = Array.from({ length: 66 }, (_, index) => index * 512);
        await ensurePartitionStarts(db, starts);
        const contributionQuery = buildValidationPartitionContributionQuery({
            partitionStart: 0,
            partitionEnd: 512,
            nextRollupHourStart: new Date('2026-03-01T00:00:00.000Z'),
            configuredPublisherMasterKeys: [PUBLISHER_A],
        });
        const explained = await db.execute(sql`explain (format json) ${contributionQuery}`);
        const plan = (explained.rows[0] as { 'QUERY PLAN'?: unknown } | undefined)?.['QUERY PLAN'];
        const relationNames = [...collectRelationNames(plan)].filter((name) => /^validation_p\d+$/.test(name));
        expect(relationNames).toContain('validation_p0');
        expect(relationNames.filter((name) => name !== 'validation_p0')).toEqual([]);
    });

    it('archives every bounded canonical full/full pair atomically before retirement', async () => {
        const db = h.db;
        const hashA = 'A'.repeat(64);
        const hashB = 'B'.repeat(64);
        const hashC = 'C'.repeat(64);
        await Promise.all(['VAL_A', 'VAL_B'].map((key) => seedValidator(db, key)));
        await ensurePartitionStarts(db, [0, 512]);
        await db.delete(validationRetentionState);
        await db.insert(validationRetentionState).values({ rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: 512 });

        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: hashC,
            signingTime: '2026-03-01T01:00:03.000Z',
            arrivalTime: '2026-03-01T01:00:01.000Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: hashA,
            signingTime: '2026-03-01T01:00:01.000Z',
            arrivalTime: '2026-03-01T01:00:03.000Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: hashB,
            arrivalTime: '2026-03-01T01:00:02.000Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 101,
            ledgerHash: hashA,
            status: 'full',
            arrivalTime: '2026-03-01T01:01:00.000Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 101,
            ledgerHash: hashB,
            status: 'partial',
            arrivalTime: '2026-03-01T01:01:01.000Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 102,
            ledgerHash: hashA,
            status: 'partial',
            arrivalTime: '2026-03-01T01:02:00.000Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 102,
            ledgerHash: hashB,
            status: 'partial',
            arrivalTime: '2026-03-01T01:02:01.000Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_B',
            ledgerIndex: 100,
            ledgerHash: hashA,
            arrivalTime: '2026-03-01T01:03:00.000Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_B',
            ledgerIndex: 103,
            ledgerHash: hashB,
            arrivalTime: '2026-03-01T01:03:01.000Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 103,
            ledgerHash: hashA,
            arrivalTime: '2026-03-01T01:03:02.000Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 600,
            ledgerHash: hashA,
            arrivalTime: '2026-03-01T02:00:00.000Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 600,
            ledgerHash: hashB,
            arrivalTime: '2026-03-01T02:00:01.000Z',
        });

        await db.execute(sql`
            create function fail_equivocation_raw_floor_advance() returns trigger language plpgsql as $$
            begin
                if new.raw_floor_ledger_index > old.raw_floor_ledger_index then
                    raise exception 'injected evidence floor failure';
                end if;
                return new;
            end $$;
            create trigger fail_equivocation_raw_floor_advance
            before update of raw_floor_ledger_index on validation_retention_state
            for each row execute function fail_equivocation_raw_floor_advance()
        `);
        let failure: unknown;
        try {
            await db.transaction(async (tx) => {
                await acquireValidationRetentionExclusiveLock(tx);
                return retireValidationPartition(tx, { name: 'validation_p0', start: 0, end: 512 });
            });
        } catch (error: unknown) {
            failure = error;
        } finally {
            await db.execute(sql`
                drop trigger fail_equivocation_raw_floor_advance on validation_retention_state;
                drop function fail_equivocation_raw_floor_advance()
            `);
        }
        expect(failure).toBeDefined();
        expect(await db.select().from(equivocationEvidence)).toEqual([]);
        expect(await partitionStarts(db)).toContain(0);

        const startedAt = performance.now();
        const retired = await db.transaction(async (tx) => {
            await acquireValidationRetentionExclusiveLock(tx);
            return retireValidationPartition(tx, { name: 'validation_p0', start: 0, end: 512 });
        });
        const retirementMs = performance.now() - startedAt;

        expect(retired).toEqual({ kind: 'retired' });
        expect(retirementMs).toBeLessThan(EQUIVOCATION_RETIREMENT_BUDGET_MS);
        expect(await partitionStarts(db)).not.toContain(0);
        expect(await partitionStarts(db)).toContain(512);
        expect(
            await db
                .select()
                .from(equivocationEvidence)
                .orderBy(equivocationEvidence.lowerHash, equivocationEvidence.upperHash),
        ).toEqual([
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                ledgerIndex: 100,
                lowerHash: hashA,
                upperHash: hashB,
                lowerSigningTime: new Date('2026-03-01T01:00:01.000Z'),
                lowerArrivalTime: new Date('2026-03-01T01:00:03.000Z'),
                upperSigningTime: null,
                upperArrivalTime: new Date('2026-03-01T01:00:02.000Z'),
            }),
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                ledgerIndex: 100,
                lowerHash: hashA,
                upperHash: hashC,
            }),
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                ledgerIndex: 100,
                lowerHash: hashB,
                upperHash: hashC,
            }),
        ]);
    }, 30_000);

    it('keeps the evidence join partition-bounded under populated high-multiplicity load', async () => {
        const db = h.db;
        const observedAt = new Date('2026-03-01T01:00:00.000Z');
        const ordinaryValidators = Array.from({ length: 32 }, (_, index) => `VAL_LOAD_${index}`);
        await db
            .insert(validator)
            .values([
                { masterKey: 'VAL_HIGH', firstSeen: observedAt },
                ...ordinaryValidators.map((masterKey) => ({ masterKey, firstSeen: observedAt })),
            ]);
        await ensurePartitionStarts(db, [0, 512]);
        // Roughly one full validation from 32 validators for every ledger in both adjacent
        // 512-ledger partitions makes partition pruning and retirement cost representative.
        await db.execute(sql`
            insert into validation (
                validator_master_key, ledger_index, ledger_hash, status, signing_time, arrival_time
            )
            select
                loaded.master_key,
                ledger.index,
                upper(md5(loaded.master_key || ':' || ledger.index::text))
                    || upper(md5('salt:' || loaded.master_key || ':' || ledger.index::text)),
                'full',
                null,
                ${observedAt}
            from validator loaded
            cross join generate_series(1, 1023) ledger(index)
            where loaded.master_key like 'VAL_LOAD_%'
        `);
        const highHashes = Array.from({ length: 32 }, (_, index) => canonicalLedgerHash(`high-${index}`));
        await db.insert(validation).values(
            highHashes.flatMap((ledgerHash, index) => [
                {
                    validatorMasterKey: 'VAL_HIGH',
                    ledgerIndex: 300,
                    ledgerHash,
                    status: 'full' as const,
                    signingTime: null,
                    arrivalTime: new Date(observedAt.getTime() + index),
                },
                {
                    validatorMasterKey: 'VAL_HIGH',
                    ledgerIndex: 600,
                    ledgerHash,
                    status: 'full' as const,
                    signingTime: null,
                    arrivalTime: new Date(observedAt.getTime() + index),
                },
            ]),
        );
        const populated = await db.execute(sql`
            select tableoid::regclass::text as partition, count(*)::int as count
            from validation
            group by tableoid
            order by partition
        `);
        expect(populated.rows).toEqual([
            { partition: 'validation_p0', count: 16_384 },
            { partition: 'validation_p512', count: 16_416 },
        ]);

        const explained = await db.execute(sql`
            explain (analyze, buffers, format json)
            select lower_validation.validator_master_key, lower_validation.ledger_index,
                   lower_validation.ledger_hash, upper_validation.ledger_hash
            from validation lower_validation
            join validation upper_validation
              on upper_validation.validator_master_key = lower_validation.validator_master_key
             and upper_validation.ledger_index = lower_validation.ledger_index
             and lower_validation.ledger_hash collate "C" < upper_validation.ledger_hash collate "C"
            where lower_validation.ledger_index >= 0
              and lower_validation.ledger_index < 512
              and upper_validation.ledger_index >= 0
              and upper_validation.ledger_index < 512
              and lower_validation.status = 'full'
              and upper_validation.status = 'full'
        `);
        const plan = (explained.rows[0] as { 'QUERY PLAN'?: unknown } | undefined)?.['QUERY PLAN'];
        const root = Array.isArray(plan) ? (plan[0] as Record<string, unknown> | undefined) : undefined;
        const executionTime = root?.['Execution Time'];
        const planningTime = root?.['Planning Time'];
        expect(typeof executionTime).toBe('number');
        expect(typeof planningTime).toBe('number');
        if (typeof executionTime === 'number') {
            expect(executionTime).toBeLessThan(EQUIVOCATION_RETIREMENT_BUDGET_MS);
        }
        expect(JSON.stringify(plan)).toMatch(/"Shared (?:Hit|Read) Blocks":\d+/);
        const relationNames = [...collectRelationNames(plan)].filter((name) => /^validation_p\d+$/.test(name));
        expect(relationNames).toContain('validation_p0');
        expect(relationNames.filter((name) => name !== 'validation_p0')).toEqual([]);

        await db.delete(validationRetentionState);
        await db.insert(validationRetentionState).values({ rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: 512 });
        const startedAt = performance.now();
        await db.transaction(async (tx) => {
            await acquireValidationRetentionExclusiveLock(tx);
            await retireValidationPartition(tx, { name: 'validation_p0', start: 0, end: 512 });
        });
        const retirementMs = performance.now() - startedAt;

        expect(retirementMs).toBeLessThan(EQUIVOCATION_RETIREMENT_BUDGET_MS);
        expect(await db.select().from(equivocationEvidence)).toHaveLength((32 * 31) / 2);
        const retained = await db.execute(sql`
            select count(*)::int as count from validation where ledger_index >= 512
        `);
        expect(retained.rows).toEqual([{ count: 16_416 }]);
    }, 30_000);

    it('rolls classification back after contribution insertion and retries without duplicate counters', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);
        await seedLedger(db, 100, '2026-03-01T01:10:00.000Z');
        await seedLedger(db, 512, '2026-03-01T01:40:00.000Z');
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            arrivalTime: '2026-03-01T01:10:00.300Z',
        });
        await db.execute(sql`
            create function fail_classified_floor_advance() returns trigger language plpgsql as $$
            begin
                if new.classified_floor_ledger_index > old.classified_floor_ledger_index then
                    raise exception 'injected classified floor failure';
                end if;
                return new;
            end $$;
            create trigger fail_classified_floor_advance
            before update of classified_floor_ledger_index on validation_retention_state
            for each row execute function fail_classified_floor_advance()
        `);

        let injectedFailure: unknown;
        try {
            await runValidationCompaction(db, compactionOpts());
        } catch (error: unknown) {
            injectedFailure = error;
        } finally {
            await db.execute(sql`
                drop trigger fail_classified_floor_advance on validation_retention_state;
                drop function fail_classified_floor_advance()
            `);
        }
        expect(injectedFailure).toMatchObject({
            cause: expect.objectContaining({ message: 'injected classified floor failure' }),
        });
        expect(await db.select().from(validationPartitionRollupHourly)).toHaveLength(0);
        expect(await db.select().from(validationRetentionState)).toHaveLength(0);
        const retried = progressed(await runValidationCompaction(db, compactionOpts()));
        expect(retried.classification).toMatchObject({
            kind: 'classified',
            range: { start: 0, endExclusive: 512 },
        });
        expect(await db.select().from(validationPartitionRollupHourly)).toEqual([
            expect.objectContaining({ partitionStart: 0, opportunityCount: 1, signedInWindow: 1 }),
        ]);
        expect(await runValidationCompaction(db, compactionOpts())).toEqual({ kind: 'caught_up' });
        expect(await db.select().from(validationPartitionRollupHourly)).toHaveLength(1);
    });

    it('rolls final publication, contribution consumption, daily rebuild, and cursor advancement back together', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);
        await seedLedger(db, 100, '2026-03-01T23:10:00.000Z');
        await seedLedger(db, 512, '2026-03-02T01:00:00.000Z');
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            arrivalTime: '2026-03-01T23:10:00.300Z',
        });
        await db.execute(sql`
            create function fail_final_rollup_cursor_advance() returns trigger language plpgsql as $$
            begin
                if old.next_rollup_hour_start is not null
                    and new.next_rollup_hour_start > old.next_rollup_hour_start then
                    raise exception 'injected final rollup cursor failure';
                end if;
                return new;
            end $$;
            create trigger fail_final_rollup_cursor_advance
            before update of next_rollup_hour_start on validation_retention_state
            for each row execute function fail_final_rollup_cursor_advance()
        `);

        let injectedFailure: unknown;
        try {
            await runValidationCompaction(db, compactionOpts());
        } catch (error: unknown) {
            injectedFailure = error;
        } finally {
            await db.execute(sql`
                drop trigger fail_final_rollup_cursor_advance on validation_retention_state;
                drop function fail_final_rollup_cursor_advance()
            `);
        }
        expect(injectedFailure).toMatchObject({
            cause: expect.objectContaining({ message: 'injected final rollup cursor failure' }),
        });
        expect(await db.select().from(validationPartitionRollupHourly)).toHaveLength(0);
        expect(await db.select().from(validationRollupHourly)).toHaveLength(0);
        expect(await db.select().from(validationRollupDaily)).toHaveLength(0);
        expect(await db.select().from(validationRetentionState)).toHaveLength(0);

        const retry = progressed(await runValidationCompaction(db, compactionOpts()));
        expect(retry).toMatchObject({
            classification: { kind: 'classified', range: { start: 0, endExclusive: 512 } },
            finalization: {
                kind: 'finalized',
                range: {
                    hourStart: new Date('2026-03-01T23:00:00.000Z'),
                    hourEndExclusive: new Date('2026-03-02T01:00:00.000Z'),
                },
                hourCount: 2,
                rollups: { rowCount: 1, distinctValidatorCount: 1 },
            },
        });
        expect(await db.select().from(validationPartitionRollupHourly)).toHaveLength(0);
        expect(await db.select().from(validationRollupHourly)).toEqual([
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                hourStart: new Date('2026-03-01T23:00:00.000Z'),
                opportunityCount: 1,
                signedInWindow: 1,
            }),
        ]);
        expect(await db.select().from(validationRollupDaily)).toEqual([
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                dayStart: new Date('2026-03-01T00:00:00.000Z'),
                opportunityCount: 1,
                signedInWindow: 1,
            }),
        ]);
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({
                classifiedFloorLedgerIndex: 512,
                nextRollupHourStart: new Date('2026-03-02T01:00:00.000Z'),
            }),
        ]);
        const published = await db.select().from(validationRollupHourly);
        expect(await runValidationCompaction(db, compactionOpts())).toEqual({ kind: 'caught_up' });
        expect(await db.select().from(validationRollupHourly)).toEqual(published);
    });

    it('commits classification when DROP times out, then archives a fork formed before deletion', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);
        await seedLedger(db, 100, '2026-03-01T01:10:00.000Z');
        await seedLedger(db, 512, '2026-03-01T01:40:00.000Z');
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z');
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            arrivalTime: '2026-03-01T01:10:00.300Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: 'other100',
            arrivalTime: '2026-03-01T01:10:00.400Z',
        });
        expect(progressed(await runValidationCompaction(db, compactionOpts())).classification).toMatchObject({
            kind: 'classified',
            range: { start: 0, endExclusive: 512 },
        });

        await seedLedger(db, 100, '2026-03-01T01:10:01.000Z', 'fork100');
        await ensureValidationPartition(db, 2560);
        const blocker = new pg.Pool({ connectionString: h.connectionString });
        const client = await blocker.connect();
        const blockerDb = drizzle(client, { schema });
        await client.query('begin');
        await blockerDb.select({ count: sql<number>`count(*)` }).from(validation);

        try {
            const blocked = progressed(await runValidationCompaction(db, compactionOpts()));
            expect(blocked).toMatchObject({
                classification: { kind: 'classified', range: { start: 512, endExclusive: 1024 } },
                finalization: {
                    kind: 'finalized',
                    range: {
                        hourStart: new Date('2026-03-01T01:00:00.000Z'),
                        hourEndExclusive: new Date('2026-03-01T03:00:00.000Z'),
                    },
                    hourCount: 2,
                    rollups: { rowCount: 1, distinctValidatorCount: 1 },
                },
                retirement: {
                    kind: 'deferred',
                    range: { start: 0, endExclusive: 512 },
                    reason: 'drop_lock_timeout',
                },
                backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 1 },
            });
            expect(await db.select().from(validationRetentionState)).toEqual([
                expect.objectContaining({ rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: 1024 }),
            ]);
            expect(await db.select().from(ledgerForkValidation)).toHaveLength(0);
            expect(await db.select().from(equivocationEvidence)).toHaveLength(0);
            expect(await partitionStarts(db)).toContain(0);
        } finally {
            await client.query('rollback');
            client.release();
            await blocker.end();
        }

        const retired = progressed(await runValidationCompaction(db, compactionOpts()));
        expect(retired).toMatchObject({
            classification: { kind: 'none' },
            finalization: { kind: 'none' },
            retirement: { kind: 'retired', range: { start: 0, endExclusive: 512 } },
            backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 0 },
        });
        expect(await partitionStarts(db)).not.toContain(0);
        expect(await db.select().from(ledgerForkValidation)).toEqual([
            expect.objectContaining({ validatorMasterKey: 'VAL_A', ledgerIndex: 100, status: 'full' }),
            expect.objectContaining({ validatorMasterKey: 'VAL_A', ledgerIndex: 100, status: 'full' }),
        ]);
        expect(await db.select().from(equivocationEvidence)).toHaveLength(1);
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 512, classifiedFloorLedgerIndex: 1024 }),
        ]);
    }, 30_000);

    it('returns committed history summaries when the later retirement transaction fails unexpectedly', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);
        await seedLedger(db, 100, '2026-03-01T01:10:00.000Z');
        await seedLedger(db, 512, '2026-03-01T01:40:00.000Z');
        await seedLedger(db, 1024, '2026-03-01T03:00:00.000Z');
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            arrivalTime: '2026-03-01T01:10:00.300Z',
        });
        const confirmedPartitions = new Set(['validation_p0']);
        const opts = { ...compactionOpts(), confirmedPartitions };
        expect(progressed(await runValidationCompaction(db, opts)).classification).toMatchObject({
            kind: 'classified',
            range: { start: 0, endExclusive: 512 },
        });
        await ensureValidationPartition(db, 2560);
        await db.execute(sql`
            create function fail_validation_raw_floor_advance() returns trigger language plpgsql as $$
            begin
                if new.raw_floor_ledger_index > old.raw_floor_ledger_index then
                    raise exception 'injected raw floor failure';
                end if;
                return new;
            end $$;
            create trigger fail_validation_raw_floor_advance
            before update of raw_floor_ledger_index on validation_retention_state
            for each row execute function fail_validation_raw_floor_advance()
        `);

        let step: ValidationCompactionStep | undefined;
        try {
            step = await runValidationCompaction(db, opts);
        } finally {
            await db.execute(sql`
                drop trigger fail_validation_raw_floor_advance on validation_retention_state;
                drop function fail_validation_raw_floor_advance()
            `);
        }

        expect(step).toMatchObject({
            kind: 'partial_failure',
            classification: {
                kind: 'classified',
                range: { start: 512, endExclusive: 1024 },
                contributions: { rowCount: 1, distinctValidatorCount: 1 },
            },
            finalization: {
                kind: 'finalized',
                range: {
                    hourStart: new Date('2026-03-01T01:00:00.000Z'),
                    hourEndExclusive: new Date('2026-03-01T03:00:00.000Z'),
                },
                hourCount: 2,
                rollups: { rowCount: 1, distinctValidatorCount: 1 },
            },
            backlog: { kind: 'unavailable' },
            retirementError: expect.objectContaining({
                cause: expect.objectContaining({ message: 'injected raw floor failure' }),
            }),
        });
        expect(await db.select().from(validationPartitionRollupHourly)).toHaveLength(0);
        expect(await db.select().from(validationRollupHourly)).toEqual([
            expect.objectContaining({ validatorMasterKey: 'VAL_A', opportunityCount: 2, signedInWindow: 1 }),
        ]);
        expect(await partitionStarts(db)).toContain(0);
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: 1024 }),
        ]);
        expect(confirmedPartitions).toContain('validation_p0');

        expect(progressed(await runValidationCompaction(db, opts))).toMatchObject({
            classification: { kind: 'none' },
            finalization: { kind: 'none' },
            retirement: { kind: 'retired', range: { start: 0, endExclusive: 512 } },
            backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 0 },
        });
    });

    it('throws normally when retirement fails without committed history work', async () => {
        const db = h.db;
        await seedDefaultUnl(db, []);
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048, 2560]);
        await db.delete(validationRetentionState);
        await db.insert(validationRetentionState).values({ rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: 1024 });
        await db.execute(sql`
            create function fail_validation_raw_floor_without_history() returns trigger language plpgsql as $$
            begin
                if new.raw_floor_ledger_index > old.raw_floor_ledger_index then
                    raise exception 'injected retirement-only failure';
                end if;
                return new;
            end $$;
            create trigger fail_validation_raw_floor_without_history
            before update of raw_floor_ledger_index on validation_retention_state
            for each row execute function fail_validation_raw_floor_without_history()
        `);

        let failure: unknown;
        try {
            await runValidationCompaction(db, compactionOpts());
        } catch (error: unknown) {
            failure = error;
        } finally {
            await db.execute(sql`
                drop trigger fail_validation_raw_floor_without_history on validation_retention_state;
                drop function fail_validation_raw_floor_without_history()
            `);
        }

        expect(failure).toMatchObject({
            cause: expect.objectContaining({ message: 'injected retirement-only failure' }),
        });
        expect(await partitionStarts(db)).toContain(0);
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: 1024 }),
        ]);
    });

    it('enforces pending-contribution safety at the physical retirement seam', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await ensureValidationPartition(db, 0);
        await db.delete(validationRetentionState);
        await db.insert(validationRetentionState).values({ rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: 512 });
        await db.insert(validationPartitionRollupHourly).values({
            ...zeroRollup('VAL_A', new Date('2026-03-01T01:00:00.000Z')),
            partitionStart: 0,
        });

        const retirement = await db.transaction(async (tx) => {
            await acquireValidationRetentionExclusiveLock(tx);
            return retireValidationPartition(tx, { name: 'validation_p0', start: 0, end: 512 });
        });

        expect(retirement).toEqual({
            kind: 'deferred',
            reason: 'pending_contributions',
            pending: {
                rowCount: 1,
                distinctValidatorCount: 1,
                hourCount: 1,
                hourStart: new Date('2026-03-01T01:00:00.000Z'),
                hourEndExclusive: new Date('2026-03-01T02:00:00.000Z'),
            },
        });
        expect(await partitionStarts(db)).toContain(0);
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 0 }),
        ]);
    });

    it('does not let newer-partition contributions block an older safe retirement candidate', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);
        await seedLedger(db, 512, '2026-03-01T01:40:00.000Z');
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 512,
            arrivalTime: '2026-03-01T01:40:00.300Z',
        });

        expect(progressed(await runValidationCompaction(db, compactionOpts()))).toMatchObject({
            classification: {
                kind: 'classified',
                range: { start: 0, endExclusive: 512 },
                contributions: { rowCount: 0 },
            },
            finalization: { kind: 'none' },
            retirement: { kind: 'none' },
        });

        await ensureValidationPartition(db, 2560);
        expect(progressed(await runValidationCompaction(db, compactionOpts()))).toMatchObject({
            classification: {
                kind: 'classified',
                range: { start: 512, endExclusive: 1024 },
                contributions: { rowCount: 1 },
            },
            finalization: { kind: 'none' },
            retirement: { kind: 'retired', range: { start: 0, endExclusive: 512 } },
            backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 0 },
        });
        expect(await partitionStarts(db)).not.toContain(0);
        expect(await db.select().from(validationPartitionRollupHourly)).toEqual([
            expect.objectContaining({ partitionStart: 512, validatorMasterKey: 'VAL_A' }),
        ]);
    });

    it('defers retirement while exact-partition contributions remain, then finalizes and drops safely', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);
        await seedLedger(db, 100, '2026-03-01T01:10:00.000Z');
        await seedLedger(db, 512, '2026-03-01T01:40:00.000Z');
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            arrivalTime: '2026-03-01T01:10:00.300Z',
        });
        const confirmedPartitions = new Set(['validation_p0']);
        const opts = { ...compactionOpts(), confirmedPartitions };

        expect(progressed(await runValidationCompaction(db, opts))).toMatchObject({
            classification: {
                kind: 'classified',
                range: { start: 0, endExclusive: 512 },
                contributions: {
                    rowCount: 1,
                    distinctValidatorCount: 1,
                    hourStart: new Date('2026-03-01T01:00:00.000Z'),
                    hourEndExclusive: new Date('2026-03-01T02:00:00.000Z'),
                },
            },
            finalization: { kind: 'none' },
            retirement: { kind: 'none' },
        });

        await ensureValidationPartition(db, 2560);
        const deferred = progressed(await runValidationCompaction(db, opts));
        expect(deferred).toMatchObject({
            classification: { kind: 'classified', range: { start: 512, endExclusive: 1024 } },
            finalization: { kind: 'none' },
            retirement: {
                kind: 'deferred',
                range: { start: 0, endExclusive: 512 },
                reason: 'pending_contributions',
                pending: {
                    rowCount: 1,
                    distinctValidatorCount: 1,
                    hourCount: 1,
                    hourStart: new Date('2026-03-01T01:00:00.000Z'),
                    hourEndExclusive: new Date('2026-03-01T02:00:00.000Z'),
                },
            },
            backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 1 },
        });
        const pendingRows = await db.select().from(validationPartitionRollupHourly);
        const pendingState = await db.select().from(validationRetentionState);
        const pendingPartitionStarts = await partitionStarts(db);
        expect(pendingRows).toHaveLength(2);
        expect(pendingPartitionStarts).toContain(0);
        expect(pendingState).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: 1024 }),
        ]);
        expect(confirmedPartitions).toContain('validation_p0');

        const retryPool = new pg.Pool({ connectionString: h.connectionString });
        const retryClient = await retryPool.connect();
        const retryDb = drizzle(retryClient, { schema });
        try {
            expect(await runValidationCompaction(retryDb, opts)).toMatchObject({
                kind: 'deferred',
                retirement: {
                    kind: 'deferred',
                    range: { start: 0, endExclusive: 512 },
                    reason: 'pending_contributions',
                    pending: {
                        rowCount: 1,
                        distinctValidatorCount: 1,
                        hourCount: 1,
                        hourStart: new Date('2026-03-01T01:00:00.000Z'),
                        hourEndExclusive: new Date('2026-03-01T02:00:00.000Z'),
                    },
                },
                backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 1 },
            });
        } finally {
            retryClient.release();
            await retryPool.end();
        }
        expect(await db.select().from(validationPartitionRollupHourly)).toEqual(pendingRows);
        expect(await db.select().from(validationRetentionState)).toEqual(pendingState);
        expect(await partitionStarts(db)).toEqual(pendingPartitionStarts);
        expect(confirmedPartitions).toContain('validation_p0');

        await seedLedger(db, 1024, '2026-03-01T02:00:00.000Z');
        const retired = progressed(await runValidationCompaction(db, opts));
        expect(retired).toMatchObject({
            classification: { kind: 'none' },
            finalization: {
                kind: 'finalized',
                range: {
                    hourStart: new Date('2026-03-01T01:00:00.000Z'),
                    hourEndExclusive: new Date('2026-03-01T02:00:00.000Z'),
                },
                hourCount: 1,
                rollups: { rowCount: 1, distinctValidatorCount: 1 },
            },
            retirement: { kind: 'retired', range: { start: 0, endExclusive: 512 } },
            backlog: { classifiablePartitionCount: 0, retirementCandidateCount: 0 },
        });
        expect(await db.select().from(validationPartitionRollupHourly)).toHaveLength(0);
        expect(await partitionStarts(db)).not.toContain(0);
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 512, classifiedFloorLedgerIndex: 1024 }),
        ]);
        expect(confirmedPartitions).not.toContain('validation_p0');
        expect(await runValidationCompaction(db, opts)).toEqual({ kind: 'caught_up' });
    });

    it('initializes cutover once, preserves older output, separates below-cursor evidence, and rebuilds midnight', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await ensurePartitionStarts(db, [512, 1024, 1536, 2048, 2560]);
        await db.insert(validationRetentionState).values({ rawFloorLedgerIndex: 512, classifiedFloorLedgerIndex: 512 });
        await seedLedger(db, 600, '2026-03-01T22:30:00.000Z');
        await seedLedger(db, 601, '2026-03-01T23:10:00.000Z');
        await seedLedger(db, 1024, '2026-03-02T01:00:00.000Z');
        await db.insert(validationRollupHourly).values([
            { ...zeroRollup('VAL_A', new Date('2026-03-01T22:00:00.000Z')), opportunityCount: 2 },
            { ...zeroRollup('VAL_A', new Date('2026-03-01T23:00:00.000Z')), opportunityCount: 99 },
        ]);
        await db.insert(validationRollupDaily).values({
            ...zeroRollup('VAL_A', new Date('2026-03-01T00:00:00.000Z')),
            dayStart: new Date('2026-03-01T00:00:00.000Z'),
            opportunityCount: 99,
        });

        const cutover = progressed(await runValidationCompaction(db, compactionOpts()));
        expect(cutover).toMatchObject({
            classification: { kind: 'classified', range: { start: 512, endExclusive: 1024 } },
            finalization: {
                kind: 'finalized',
                range: {
                    hourStart: new Date('2026-03-01T23:00:00.000Z'),
                    hourEndExclusive: new Date('2026-03-02T01:00:00.000Z'),
                },
                hourCount: 2,
            },
            diagnostics: {
                cutoverSkippedLedgerIndexCount: 1,
                anomalousBelowCursorLedgerIndexCount: 0,
            },
        });
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({
                initialRollupHourStart: new Date('2026-03-01T23:00:00.000Z'),
                nextRollupHourStart: new Date('2026-03-02T01:00:00.000Z'),
            }),
        ]);
        expect(await db.select().from(validationRollupHourly).orderBy(validationRollupHourly.hourStart)).toEqual([
            expect.objectContaining({ hourStart: new Date('2026-03-01T22:00:00.000Z'), opportunityCount: 2 }),
            expect.objectContaining({ hourStart: new Date('2026-03-01T23:00:00.000Z'), opportunityCount: 1 }),
        ]);
        expect(await db.select().from(validationRollupDaily)).toEqual([
            expect.objectContaining({
                dayStart: new Date('2026-03-01T00:00:00.000Z'),
                opportunityCount: 3,
            }),
        ]);

        await ensureValidationPartition(db, 3072);
        await seedLedger(db, 1025, '2026-03-01T23:30:00.000Z');
        await seedLedger(db, 1536, '2026-03-02T02:00:00.000Z');
        const preserved = await db.select().from(validationRollupHourly).orderBy(validationRollupHourly.hourStart);
        const preservedDaily = await db.select().from(validationRollupDaily).orderBy(validationRollupDaily.dayStart);
        const anomaly = progressed(await runValidationCompaction(db, compactionOpts()));
        expect(anomaly.diagnostics).toMatchObject({
            cutoverSkippedLedgerIndexCount: 0,
            anomalousBelowCursorLedgerIndexCount: 1,
            anomalousBelowCursorFirstIndex: 1025,
            anomalousBelowCursorLastIndex: 1025,
        });
        expect(
            (await db.select().from(validationRollupHourly)).filter((row) => row.hourStart < new Date('2026-03-02')),
        ).toEqual(preserved);
        expect(await db.select().from(validationRollupDaily).orderBy(validationRollupDaily.dayStart)).toEqual(
            preservedDaily,
        );
    });

    it('classifies late full, partial-only, fork hash confirmation, and every latency bucket', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);

        const evidence = [
            { ledgerIndex: 100, arrivalTime: '2026-03-01T01:00:00.300Z' },
            { ledgerIndex: 101, arrivalTime: '2026-03-01T01:01:00.800Z' },
            { ledgerIndex: 102, arrivalTime: '2026-03-01T01:02:01.500Z' },
            { ledgerIndex: 103, arrivalTime: '2026-03-01T01:03:03.000Z' },
            { ledgerIndex: 104, arrivalTime: '2026-03-01T01:04:06.000Z' },
            { ledgerIndex: 105, arrivalTime: '2026-03-01T01:05:12.000Z' },
            { ledgerIndex: 106, arrivalTime: '2026-03-01T01:06:30.000Z' },
        ] as const;
        for (const item of evidence) {
            const minute = String(item.ledgerIndex - 100).padStart(2, '0');
            await seedLedger(db, item.ledgerIndex, `2026-03-01T01:${minute}:00.000Z`);
            await seedValidation(db, {
                validatorMasterKey: 'VAL_A',
                ledgerIndex: item.ledgerIndex,
                arrivalTime: item.arrivalTime,
            });
        }

        await seedLedger(db, 107, '2026-03-01T01:07:00.000Z');
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 107,
            status: 'partial',
            arrivalTime: '2026-03-01T01:07:01.000Z',
        });
        await seedLedger(db, 108, '2026-03-01T01:08:00.000Z');
        await seedLedger(db, 108, '2026-03-01T01:08:00.000Z', 'fork108');
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 108,
            ledgerHash: 'fork108',
            arrivalTime: '2026-03-01T01:08:00.400Z',
        });
        await seedLedger(db, 109, '2026-03-01T01:09:00.000Z');
        await seedLedger(db, 109, '2026-03-01T01:09:00.000Z', 'fork109');
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 109,
            ledgerHash: 'unconfirmed109',
            arrivalTime: '2026-03-01T01:09:00.400Z',
        });
        await seedLedger(db, 512, '2026-03-01T03:00:00.000Z');

        const step = progressed(await runValidationCompaction(db, compactionOpts()));
        expect(step).toMatchObject({
            classification: { kind: 'classified', range: { start: 0, endExclusive: 512 } },
            finalization: { kind: 'finalized', hourCount: 2 },
        });
        expect(await db.select().from(validationRollupHourly)).toEqual([
            {
                ...zeroRollup('VAL_A', new Date('2026-03-01T01:00:00.000Z')),
                opportunityCount: 10,
                signedInWindow: 6,
                fullInWindowObserved: 6,
                lateFullOnly: 2,
                partialOnly: 1,
                confirmedFullObserved: 8,
                unconfirmedFullObserved: 1,
                validationObserved: 10,
                arrLt500ms: 2,
                arrLt1s: 1,
                arrLt2s: 1,
                arrLt4s: 1,
                arrLt8s: 1,
                arrLt30s: 1,
                arrGte30s: 1,
            },
        ]);
    });

    it('preserves configured-publisher union, list precedence, gap, NegativeUNL, and observed-only semantics', async () => {
        const db = h.db;
        await Promise.all(['VAL_A', 'VAL_B', 'VAL_C'].map((key) => seedValidator(db, key)));
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-01T05:00:00.000Z',
            validators: ['VAL_A', 'VAL_C'],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 2,
            acceptedAt: '2026-03-01T00:30:00.000Z',
            effectiveTime: '2026-03-01T01:00:00.000Z',
            expirationTime: '2026-03-01T03:00:00.000Z',
            validators: ['VAL_B', 'VAL_C'],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_A,
            listSequence: 3,
            acceptedAt: '2026-03-01T03:00:00.000Z',
            expirationTime: '2026-03-01T04:00:00.000Z',
            validators: ['VAL_C'],
        });
        await seedUnl(db, {
            publisherId: PUBLISHER_B,
            listSequence: 1,
            acceptedAt: '2026-03-01T00:00:00.000Z',
            expirationTime: '2026-03-01T03:00:00.000Z',
            validators: ['VAL_A', 'VAL_C'],
        });
        await db.insert(negativeUnl).values([
            { validatorMasterKey: 'VAL_C', disabledFromIndex: 101, disabledToIndex: 102 },
            { validatorMasterKey: 'VAL_C', disabledFromIndex: 104, disabledToIndex: 105 },
        ]);
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);
        await seedLedger(db, 99, '2026-02-28T23:30:00.000Z');
        await seedLedger(db, 100, '2026-03-01T00:30:00.000Z');
        await seedLedger(db, 101, '2026-03-01T01:30:00.000Z');
        await seedLedger(db, 102, '2026-03-01T02:30:00.000Z');
        await seedLedger(db, 104, '2026-03-01T03:30:00.000Z');
        await seedLedger(db, 103, '2026-03-01T06:00:00.000Z');
        await seedLedger(db, 512, '2026-03-01T07:00:00.000Z');
        await seedValidation(db, {
            validatorMasterKey: 'VAL_C',
            ledgerIndex: 101,
            arrivalTime: '2026-03-01T01:30:00.300Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_C',
            ledgerIndex: 104,
            arrivalTime: '2026-03-01T03:30:00.300Z',
        });

        const step = progressed(await runValidationCompaction(db, compactionOpts([PUBLISHER_A, PUBLISHER_B])));
        expect(step.diagnostics).toMatchObject({
            excludedInitialUnlLedgerIndexCount: 1,
            excludedInitialUnlFirstIndex: 99,
            excludedInitialUnlLastIndex: 99,
            excludedInternalUnlLedgerIndexCount: 1,
            excludedInternalUnlFirstIndex: 103,
            excludedInternalUnlLastIndex: 103,
        });
        const rows = await db.select().from(validationRollupHourly);
        const row = (key: string, hour: string) =>
            rows.find(
                (candidate) =>
                    candidate.validatorMasterKey === key && candidate.hourStart.getTime() === new Date(hour).getTime(),
            );
        expect(row('VAL_A', '2026-03-01T00:00:00.000Z')).toMatchObject({ opportunityCount: 1 });
        expect(row('VAL_B', '2026-03-01T01:00:00.000Z')).toMatchObject({ opportunityCount: 1 });
        expect(row('VAL_C', '2026-03-01T01:00:00.000Z')).toMatchObject({
            opportunityCount: 0,
            validationObserved: 1,
        });
        expect(row('VAL_C', '2026-03-01T02:00:00.000Z')).toMatchObject({ opportunityCount: 1 });
        expect(row('VAL_C', '2026-03-01T03:00:00.000Z')).toMatchObject({
            opportunityCount: 0,
            validationObserved: 1,
        });
    });

    it('diagnoses a missing anchor while later anchored evidence finalizes exact output and advances the cursor', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);
        await seedLedger(db, 100, '2026-03-01T01:10:00.000Z');
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            arrivalTime: '2026-03-01T01:10:00.300Z',
        });
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 101,
            arrivalTime: '2026-03-01T01:11:00.300Z',
        });
        await seedLedger(db, 512, '2026-03-01T03:00:00.000Z');

        const step = progressed(await runValidationCompaction(db, compactionOpts()));
        expect(step).toMatchObject({
            classification: { kind: 'classified', range: { start: 0, endExclusive: 512 } },
            finalization: { kind: 'finalized', hourCount: 2 },
            diagnostics: {
                excludedMissingLedgerIndexCount: 1,
                excludedMissingLedgerFirstIndex: 101,
                excludedMissingLedgerLastIndex: 101,
            },
        });
        expect(await db.select().from(validationRollupHourly)).toEqual([
            {
                ...zeroRollup('VAL_A', new Date('2026-03-01T01:00:00.000Z')),
                opportunityCount: 1,
                signedInWindow: 1,
                fullInWindowObserved: 1,
                confirmedFullObserved: 1,
                validationObserved: 1,
                arrLt500ms: 1,
            },
        ]);
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({
                classifiedFloorLedgerIndex: 512,
                nextRollupHourStart: new Date('2026-03-01T03:00:00.000Z'),
            }),
        ]);
    });

    it('diagnoses a missing-ledger-only partition without initializing a cursor or stalling durable progress', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);
        await seedValidation(db, {
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            arrivalTime: '2026-03-01T01:00:00.300Z',
        });

        const step = progressed(await runValidationCompaction(db, compactionOpts()));
        expect(step).toMatchObject({
            classification: {
                kind: 'classified',
                range: { start: 0, endExclusive: 512 },
                contributions: {
                    rowCount: 0,
                    distinctValidatorCount: 0,
                    hourStart: null,
                    hourEndExclusive: null,
                },
            },
            diagnostics: {
                excludedMissingLedgerIndexCount: 1,
                excludedMissingLedgerFirstIndex: 100,
                excludedMissingLedgerLastIndex: 100,
            },
        });
        expect(await db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ classifiedFloorLedgerIndex: 512, nextRollupHourStart: null }),
        ]);
        expect(await runValidationCompaction(db, compactionOpts())).toEqual({ kind: 'caught_up' });
    });

    it('orders admission against the classified floor on both sides of the advisory fence', async () => {
        const db = h.db;
        await seedValidator(db, 'VAL_A');
        await seedDefaultUnl(db, ['VAL_A']);
        await ensurePartitionStarts(db, [0, 512, 1024, 1536, 2048]);
        await seedLedger(db, 100, '2026-03-01T01:10:00.000Z');
        await seedLedger(db, 512, '2026-03-01T02:00:00.000Z');

        const beforePool = new pg.Pool({ connectionString: h.connectionString });
        const beforeClient = await beforePool.connect();
        const beforeDb = drizzle(beforeClient, { schema });
        await beforeClient.query('begin');
        await acquireValidationRetentionSharedLock(beforeDb);
        await beforeDb.insert(validation).values({
            validatorMasterKey: 'VAL_A',
            ledgerIndex: 100,
            ledgerHash: canonicalLedgerHash('h100'),
            status: 'full',
            arrivalTime: new Date('2026-03-01T01:10:00.300Z'),
        });
        const compaction = runValidationCompaction(db, compactionOpts());
        await waitForAdvisoryWaiter(db);
        await beforeClient.query('commit');
        beforeClient.release();
        await beforePool.end();
        expect(progressed(await compaction).classification).toMatchObject({
            kind: 'classified',
            range: { start: 0, endExclusive: 512 },
        });
        expect(await db.select().from(validationRollupHourly)).toEqual([
            expect.objectContaining({
                validatorMasterKey: 'VAL_A',
                hourStart: new Date('2026-03-01T01:00:00.000Z'),
                signedInWindow: 1,
            }),
        ]);

        await db.delete(validationRetentionState);
        await db.insert(validationRetentionState).values({ rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: 0 });
        const afterPool = new pg.Pool({ connectionString: h.connectionString });
        const afterClient = await afterPool.connect();
        const afterDb = drizzle(afterClient, { schema });
        await afterClient.query('begin');
        await acquireValidationRetentionExclusiveLock(afterDb);
        await afterDb
            .update(validationRetentionState)
            .set({ classifiedFloorLedgerIndex: 512 })
            .where(eq(validationRetentionState.singleton, true));
        const admission = insertValidations(
            db,
            [
                {
                    validatorMasterKey: 'VAL_A',
                    ledgerIndex: 100,
                    ledgerHash: canonicalLedgerHash('late100'),
                    status: 'full',
                    arrivalTime: new Date('2026-03-01T01:10:01.000Z'),
                },
            ],
            { observedAt: new Date('2026-03-01T02:00:00.000Z') },
        );
        await waitForAdvisoryWaiter(db);
        await afterClient.query('commit');
        afterClient.release();
        await afterPool.end();
        await admission;
        expect(
            await db
                .select()
                .from(validation)
                .where(eq(validation.ledgerHash, canonicalLedgerHash('late100'))),
        ).toHaveLength(0);
    }, 30_000);

    it('drains 66 partitions monotonically, resumes from durable floors, and becomes caught up', async () => {
        const db = h.db;
        const starts = Array.from({ length: 66 }, (_, index) => index * 512);
        await ensurePartitionStarts(db, starts);

        const records: Array<{
            readonly step: ValidationCompactionStep;
            readonly rawFloorLedgerIndex: number;
            readonly classifiedFloorLedgerIndex: number;
            readonly partitionStarts: readonly number[];
        }> = [];
        const recordStep = async (stepDb: Db, step: ValidationCompactionStep): Promise<void> => {
            const [state] = await stepDb.select().from(validationRetentionState);
            if (state === undefined) throw new Error('retention state missing during drain');
            const currentPartitionStarts = await partitionStarts(stepDb);
            const previous = records.at(-1);

            expect(state.rawFloorLedgerIndex).toBeLessThanOrEqual(state.classifiedFloorLedgerIndex);
            if (previous !== undefined) {
                expect(state.rawFloorLedgerIndex).toBeGreaterThanOrEqual(previous.rawFloorLedgerIndex);
                expect(state.classifiedFloorLedgerIndex).toBeGreaterThanOrEqual(previous.classifiedFloorLedgerIndex);
                expect(currentPartitionStarts.length).toBeLessThanOrEqual(previous.partitionStarts.length);
            }
            for (let index = 1; index < currentPartitionStarts.length; index += 1) {
                const currentStart = currentPartitionStarts[index];
                const previousStart = currentPartitionStarts[index - 1];
                if (currentStart === undefined || previousStart === undefined) {
                    throw new Error('partition layout unexpectedly sparse during drain');
                }
                expect(currentStart - previousStart).toBe(512);
            }
            if (step.kind === 'progressed') {
                expect(step.backlog.classifiablePartitionCount).toBeGreaterThanOrEqual(0);
                expect(step.backlog.retirementCandidateCount).toBeGreaterThanOrEqual(0);
            }

            records.push({
                step,
                rawFloorLedgerIndex: state.rawFloorLedgerIndex,
                classifiedFloorLedgerIndex: state.classifiedFloorLedgerIndex,
                partitionStarts: currentPartitionStarts,
            });
        };

        for (let stepIndex = 0; stepIndex < 10; stepIndex += 1) {
            const step = progressed(await runValidationCompaction(db, compactionOpts()));
            await recordStep(db, step);
        }
        const committedBeforeRestart = records.flatMap((record) =>
            record.step.kind === 'progressed' && record.step.classification.kind === 'classified'
                ? [record.step.classification.range.start]
                : [],
        );

        const restartPool = new pg.Pool({ connectionString: h.connectionString });
        const restartClient = await restartPool.connect();
        const restartDb = drizzle(restartClient, { schema });
        const resumedClassifications: number[] = [];
        try {
            for (let attempt = 0; attempt < 100; attempt += 1) {
                const step = await runValidationCompaction(restartDb, compactionOpts());
                await recordStep(restartDb, step);
                if (step.kind === 'progressed' && step.classification.kind === 'classified') {
                    resumedClassifications.push(step.classification.range.start);
                }
                if (step.kind === 'caught_up') break;
                if (step.kind === 'unl_coverage_required') {
                    throw new Error('restart unexpectedly lost configured UNL coverage');
                }
            }
        } finally {
            restartClient.release();
            await restartPool.end();
        }

        const classifiedStarts = records.flatMap((record) =>
            record.step.kind === 'progressed' && record.step.classification.kind === 'classified'
                ? [record.step.classification.range.start]
                : [],
        );
        expect(classifiedStarts).toEqual(starts.slice(0, 62));
        expect(new Set(classifiedStarts).size).toBe(classifiedStarts.length);
        expect(resumedClassifications.every((start) => !committedBeforeRestart.includes(start))).toBe(true);
        expect(
            records.some(
                (record) =>
                    record.step.kind === 'progressed' &&
                    record.step.classification.kind === 'classified' &&
                    record.step.retirement.kind === 'retired',
            ),
        ).toBe(true);
        expect(records.some((record) => record.rawFloorLedgerIndex < record.classifiedFloorLedgerIndex)).toBe(true);
        expect(records.at(-1)?.step).toEqual({ kind: 'caught_up' });
        expect(records.at(-1)).toMatchObject({
            rawFloorLedgerIndex: 61 * 512,
            classifiedFloorLedgerIndex: 62 * 512,
            partitionStarts: starts.slice(61),
        });
        expect(await partitionStarts(db)).toEqual(starts.slice(61));
        expect(await runValidationCompaction(db, compactionOpts())).toEqual({ kind: 'caught_up' });
    }, 120_000);

    it('returns the exact UNL coverage result without touching durable state', async () => {
        await ensureValidationPartition(h.db, 0);
        expect(
            await runValidationCompaction(h.db, {
                hotWindowLedgers: 1024,
                configuredPublisherMasterKeys: [],
            }),
        ).toEqual({ kind: 'unl_coverage_required' });
        expect(await h.db.select().from(validationRetentionState)).toHaveLength(0);
    });
});
