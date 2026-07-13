import { describe, it, expect, beforeAll, afterAll, afterEach } from '@jest/globals';
import {
    classifyManifestSequence,
    parseAmendmentId,
    parseCrawlRunId,
    parseLedgerHash,
    parseLedgerIndex,
    parseManifestSequence,
    parsePublisherMasterPublicKey,
    parseUnlListSequence,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    parseXrplServerVersion,
    Result,
    type AmendmentFeatureObservation,
    type AmendmentFeatureSnapshotObservation,
    type CrawlRunId,
    type LedgerIndex,
    type NegativeUnlSnapshotObservation,
    type PublisherMasterPublicKey,
    type UnlSnapshotObservation,
    type ValidatorMasterPublicKey,
} from '@vhs-plus/domain';
import { eq, sql } from 'drizzle-orm';
import {
    startTestDb,
    describeDb,
    truncateAll,
    ensureProbePartition,
    expectRejectsWithCode,
    firstRow,
    type TestDb,
} from './support/pg.ts';
import { validationPartitionName } from '../src/partitioning.ts';
import type { Db } from '../src/db.ts';
import * as validationRepository from '../src/repositories/validators.ts';
import * as manifests from '../src/repositories/manifests.ts';
import * as ledgers from '../src/repositories/ledgers.ts';
import * as amendments from '../src/repositories/amendments.ts';
import * as nodes from '../src/repositories/nodes.ts';
import * as unl from '../src/repositories/unl.ts';
import { PublisherManifestConflictError, UnlSequenceConflictError } from '../src/errors.ts';
import * as ops from '../src/repositories/ops.ts';
import * as crawlRuns from '../src/repositories/crawl.ts';
import {
    validator,
    amendment,
    amendmentStatus,
    publisher,
    ledger,
    ledgerBranch,
    ledgerFork,
    validation,
    validatorStatus,
    amendmentVote,
    amendmentVoteEntry,
    manifest,
    nodeGeo,
    node,
    nodeVersion,
    nodeState,
    nodeCoverage,
    nodePruneEvent,
    nodeProbe,
    nodeConnectionSession,
    unlList,
    unlListEntry,
    publisherManifest,
    negativeUnl,
    observerStatus,
    crawlRun,
    collectorEvent,
} from '../src/schema/index.ts';

const validators = {
    ...validationRepository,
    insertValidations(db: Db, rows: Parameters<typeof validationRepository.insertValidations>[1]): Promise<void> {
        return validationRepository.insertValidations(db, rows, {
            observedAt: new Date('2026-04-01T00:00:00.000Z'),
        });
    },
};

function crawlRunId(value: number): CrawlRunId {
    const result = parseCrawlRunId(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function validatorKey(value: string): ValidatorMasterPublicKey {
    const result = parseValidatorMasterPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function publisherKey(value: string): PublisherMasterPublicKey {
    const result = parsePublisherMasterPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function signingKey(value: string) {
    const result = parseValidatorSigningPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function manifestSeq(value: number) {
    const result = parseManifestSequence(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function activeManifestSeq(value: number) {
    const classified = classifyManifestSequence(manifestSeq(value));
    if (classified.revoked) {
        throw new Error('active manifest fixture cannot use the revocation sequence');
    }
    return classified.seq;
}

function revocationManifestSeq() {
    const classified = classifyManifestSequence(manifestSeq(0xffffffff));
    if (!classified.revoked) {
        throw new Error('revocation manifest fixture was classified as active');
    }
    return classified.seq;
}

function unlListSeq(value: number) {
    const result = parseUnlListSequence(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function ledgerIndex(value: number) {
    const result = parseLedgerIndex(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function ledgerHash(value: string) {
    const result = parseLedgerHash(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function serverVersion(value: string) {
    const result = parseXrplServerVersion(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function amendmentId(value: string) {
    const result = parseAmendmentId(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function deferred(): { readonly promise: Promise<void>; readonly resolve: () => void } {
    let resolve!: () => void;
    const promise = new Promise<void>((done) => {
        resolve = done;
    });
    return { promise, resolve };
}

async function waitForConcurrentLockWait(db: Db): Promise<void> {
    for (let attempt = 0; attempt < 100; attempt += 1) {
        const result = await db.execute(sql`
            select exists (
                select 1
                from pg_stat_activity
                where pid <> pg_backend_pid()
                    and state = 'active'
                    and wait_event_type = 'Lock'
            ) as blocked
        `);
        if (result.rows[0]?.blocked === true) return;
        await new Promise((resolve) => setTimeout(resolve, 10));
    }
    throw new Error('timed out waiting for a concurrent database lock');
}

const amendmentIdA = 'A'.repeat(64);
const publisherIdA = `ED${'1'.repeat(64)}`;
const validatorIdA = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
const validatorIdB = 'nHBWa56Vr7csoFcCnEPzCCKVvnDQw3L28mATgHYQMGtbEfUjuYyB';

function publisherManifestRow(seq = 1) {
    return {
        publisherId: publisherIdA,
        seq,
        observedAt: new Date('2026-01-01T00:00:00.000Z'),
        signingKey: null,
        domain: null,
        revoked: false,
        manifestHex: `publisher-manifest-${seq}`,
    };
}

function unlSnapshot(sourceUri: string): UnlSnapshotObservation {
    const acceptedAt = new Date('2026-01-01T00:00:00.000Z');
    return {
        publisherPublicKey: publisherKey(publisherIdA),
        publisherName: 'Example Publisher',
        sourceUri,
        listSequence: unlListSeq(1),
        version: 1,
        effectiveTime: null,
        expirationTime: new Date('2027-01-01T00:00:00.000Z'),
        acceptedAt,
        blob: Buffer.from('{"sequence":1,"validators":[]}').toString('base64'),
        blobSha256: '1'.padStart(64, 'A').slice(0, 64),
        signature: 'ABCD',
        publisherManifest: {
            publisherPublicKey: publisherKey(publisherIdA),
            seq: manifestSeq(1),
            observedAt: acceptedAt,
            signingKey: null,
            domain: null,
            revoked: false,
            manifestHex: 'publisher-manifest-1',
        },
        entries: [],
    };
}

function negativeUnlSnapshot(over: Partial<NegativeUnlSnapshotObservation> = {}): NegativeUnlSnapshotObservation {
    return {
        ledgerIndex: ledgerIndex(200),
        ledgerCloseTime: new Date('2026-01-01T00:01:00.000Z'),
        observedAt: new Date('2026-01-01T00:01:01.000Z'),
        entries: [
            {
                validatorMasterKey: validatorKey(validatorIdA),
                firstLedgerSequence: ledgerIndex(100),
            },
        ],
        ...over,
    };
}

function amendmentHex(value: number): string {
    return value.toString(16).toUpperCase().padStart(64, '0');
}

function amendmentFeature(
    id: string,
    over: Partial<Omit<AmendmentFeatureObservation, 'amendmentId'>> = {},
): AmendmentFeatureObservation {
    return {
        amendmentId: amendmentId(id),
        name: `Feature ${id.slice(-4)}`,
        enabled: false,
        ...over,
    };
}

function featureSnapshot(
    amendments: readonly AmendmentFeatureObservation[],
    observedAt = new Date('2026-02-01T00:00:00.000Z'),
): AmendmentFeatureSnapshotObservation {
    return { observedAt, amendments };
}

// Read a manifest row's system transaction stamp. An UPDATE (even to identical values) rewrites the
// tuple and advances xmin, so an unchanged xmin proves no tuple update was issued.
async function manifestRowVersion(db: Db): Promise<string> {
    const result = await db.execute(sql`select xmin::text as xmin from manifest limit 1`);
    return (result.rows[0] as { xmin: string }).xmin;
}

// Read the range bounds of a validation partition from the catalog, or null when it does not exist.
// pg_get_expr renders a range partition bound as `FOR VALUES FROM ('<start>') TO ('<end>')`.
async function validationPartitionBound(db: Db, ledgerStart: number): Promise<string | null> {
    const name = validationPartitionName(ledgerStart);
    const result = await db.execute(
        sql`select pg_get_expr(c.relpartbound, c.oid) as bound from pg_class c where c.relname = ${name}`,
    );
    return (result.rows[0] as { bound: string | null } | undefined)?.bound ?? null;
}

describeDb('repositories', () => {
    let h: TestDb;
    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);
    afterEach(async () => {
        await truncateAll(h.db);
    });
    afterAll(async () => {
        await h?.stop();
    });

    describe('identity anchors and metadata', () => {
        it('insertValidatorIdentities is idempotent and keeps the first first_seen', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-02-01T00:00:00.000Z');
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t2 }]);
            const rows = await h.db.select().from(validator).where(eq(validator.masterKey, 'V1'));
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).firstSeen.toISOString()).toBe(t1.toISOString());
        });

        it('insertNodeIdentities is idempotent and keeps the first first_seen', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            await nodes.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: t1 }]);
            await nodes.insertNodeIdentities(h.db, [
                { publicKey: 'N1', firstSeen: new Date('2026-02-01T00:00:00.000Z') },
            ]);
            const rows = await h.db.select().from(node).where(eq(node.publicKey, 'N1'));
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).firstSeen.toISOString()).toBe(t1.toISOString());
        });

        it('insertAmendmentIds does not clobber existing metadata', async () => {
            await amendments.upsertAmendments(h.db, [{ amendmentId: amendmentIdA, name: 'Foo' }]);
            await amendments.insertAmendmentIds(h.db, [amendmentIdA]);
            const rows = await h.db.select().from(amendment).where(eq(amendment.amendmentId, amendmentIdA));
            expect(firstRow(rows).name).toBe('Foo');
        });

        it('upsertPublishers updates non-null uri and name on conflict', async () => {
            await unl.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'a', name: 'one' }]);
            await unl.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'b', name: null }]);
            const rows = await h.db.select().from(publisher).where(eq(publisher.publisherId, publisherIdA));
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).uri).toBe('b');
            expect(firstRow(rows).name).toBe('one');
        });

        it('upsertAmendments updates non-null name on conflict', async () => {
            await amendments.upsertAmendments(h.db, [{ amendmentId: amendmentIdA, name: 'Old' }]);
            await amendments.upsertAmendments(h.db, [{ amendmentId: amendmentIdA, name: null }]);
            const rows = await h.db.select().from(amendment).where(eq(amendment.amendmentId, amendmentIdA));
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).name).toBe('Old');
        });

        it('upsertPublishers merges in-batch duplicate keys before writing', async () => {
            await unl.upsertPublishers(h.db, [
                { publisherId: publisherIdA, uri: 'a', name: null },
                { publisherId: publisherIdA, uri: null, name: 'one' },
            ]);
            const rows = await h.db.select().from(publisher).where(eq(publisher.publisherId, publisherIdA));
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).uri).toBe('a');
            expect(firstRow(rows).name).toBe('one');
        });

        it('upsertAmendments merges in-batch duplicate keys before writing', async () => {
            await amendments.upsertAmendments(h.db, [
                { amendmentId: amendmentIdA, name: null },
                { amendmentId: amendmentIdA, name: 'Feature' },
            ]);
            const rows = await h.db.select().from(amendment).where(eq(amendment.amendmentId, amendmentIdA));
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).name).toBe('Feature');
        });
    });

    describe('validators and ledgers', () => {
        it('insertValidations is idempotent on the primary key', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            const row = {
                validatorMasterKey: 'V1',
                ledgerIndex: 10,
                ledgerHash: 'A'.repeat(64),
                status: 'full' as const,
                arrivalTime: new Date(),
            };
            await validators.insertValidations(h.db, [row]);
            await validators.insertValidations(h.db, [row]);
            const rows = await h.db.select().from(validation);
            expect(rows).toHaveLength(1);
        });

        it('insertValidations promotes partial to full without downgrading a full row', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'A'.repeat(64),
                    status: 'partial',
                    arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
                },
            ]);
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'A'.repeat(64),
                    status: 'full',
                    signingTime: new Date('2026-01-01T00:00:02.000Z'),
                    arrivalTime: new Date('2026-01-01T00:00:03.000Z'),
                },
            ]);
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'A'.repeat(64),
                    status: 'partial',
                    arrivalTime: new Date('2026-01-01T00:00:04.000Z'),
                },
            ]);
            const row = firstRow(await h.db.select().from(validation));
            expect(row.status).toBe('full');
            expect(row.signingTime?.toISOString()).toBe('2026-01-01T00:00:02.000Z');
            expect(row.arrivalTime.toISOString()).toBe('2026-01-01T00:00:03.000Z');
        });

        it('insertValidations folds in-batch duplicates with full winning over partial', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'A'.repeat(64),
                    status: 'partial',
                    arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
                },
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'A'.repeat(64),
                    status: 'full',
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                },
            ]);
            const rows = await h.db.select().from(validation);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).status).toBe('full');
        });

        it('insertValidations full-beats-partial fold commutes: [full, partial] yields full', async () => {
            // Mirror of the [partial, full] fold above with the batch order reversed. The merge must
            // be order-independent, so full still wins when it arrives before the partial in the batch.
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'A'.repeat(64),
                    status: 'full',
                    signingTime: new Date('2026-01-01T00:00:02.000Z'),
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                },
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'A'.repeat(64),
                    status: 'partial',
                    arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
                },
            ]);
            const rows = await h.db.select().from(validation);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).status).toBe('full');
            expect(firstRow(rows).signingTime?.toISOString()).toBe('2026-01-01T00:00:02.000Z');
        });

        it('insertValidations keeps full when a partial arrives in a later write (full-then-partial DB order)', async () => {
            // Cross-write commutativity: a full row already persisted must not be downgraded by a
            // later partial for the same (validator, ledger, hash).
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'A'.repeat(64),
                    status: 'full',
                    signingTime: new Date('2026-01-01T00:00:02.000Z'),
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                },
            ]);
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'A'.repeat(64),
                    status: 'partial',
                    arrivalTime: new Date('2026-01-01T00:00:04.000Z'),
                },
            ]);
            const row = firstRow(await h.db.select().from(validation));
            expect(row.status).toBe('full');
            expect(row.signingTime?.toISOString()).toBe('2026-01-01T00:00:02.000Z');
        });

        it('insertValidations creates the aligned partition covering the batch and lands the row', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            // Ledger 600 aligns down to the 512-wide partition starting at 512.
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 600,
                    ledgerHash: 'A'.repeat(64),
                    status: 'full',
                    arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
                },
            ]);
            expect(await validationPartitionBound(h.db, 512)).toBe("FOR VALUES FROM ('512') TO ('1024')");
            const rows = await h.db.select().from(validation).where(eq(validation.ledgerIndex, 600));
            expect(rows).toHaveLength(1);
        });

        it('insertValidations straddling an alignment boundary creates two partitions and lands all rows', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            // 511 falls in the [0, 512) partition, 512 opens the [512, 1024) partition.
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 511,
                    ledgerHash: 'A'.repeat(64),
                    status: 'full',
                    arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
                },
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 512,
                    ledgerHash: 'A'.repeat(64),
                    status: 'full',
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                },
            ]);
            expect(await validationPartitionBound(h.db, 0)).toBe("FOR VALUES FROM ('0') TO ('512')");
            expect(await validationPartitionBound(h.db, 512)).toBe("FOR VALUES FROM ('512') TO ('1024')");
            expect(await h.db.select().from(validation)).toHaveLength(2);
        });

        it('insertValidations replay across a partition boundary stays idempotent and keeps full over partial', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            const partialLow = {
                validatorMasterKey: 'V1',
                ledgerIndex: 500,
                ledgerHash: 'A'.repeat(64),
                status: 'partial' as const,
                arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
            };
            const fullHigh = {
                validatorMasterKey: 'V1',
                ledgerIndex: 513,
                ledgerHash: 'A'.repeat(64),
                status: 'full' as const,
                signingTime: new Date('2026-01-01T00:00:02.000Z'),
                arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
            };
            // First write splits across [0, 512) and [512, 1024). The replay adds a full for the low
            // ledger and a partial for the high ledger: the low row promotes, the high row holds full.
            await validators.insertValidations(h.db, [partialLow, fullHigh]);
            await validators.insertValidations(h.db, [
                { ...partialLow, status: 'full', signingTime: new Date('2026-01-01T00:00:03.000Z') },
                {
                    ...fullHigh,
                    status: 'partial',
                    signingTime: null,
                    arrivalTime: new Date('2026-01-01T00:00:09.000Z'),
                },
            ]);
            const rows = await h.db.select().from(validation).orderBy(validation.ledgerIndex);
            expect(rows.map((r) => [r.ledgerIndex, r.status])).toEqual([
                [500, 'full'],
                [513, 'full'],
            ]);
            // The high full row keeps its own signing time, unshaken by the later partial replay.
            expect(rows[1]?.signingTime?.toISOString()).toBe('2026-01-01T00:00:02.000Z');
        });

        it('recordCorroboratedLedgerBranches keeps metadata immutable and merges the earliest corroboration', async () => {
            const branch = {
                ledgerIndex: ledgerIndex(5),
                closeTime: new Date('2026-01-01T00:00:01.000Z'),
                ledgerHash: ledgerHash('A'.repeat(64)),
                txnCount: 3,
                firstCorroboratedAt: new Date('2026-01-01T00:00:04.000Z'),
            };
            await ledgers.recordCorroboratedLedgerBranches(h.db, [branch]);
            await ledgers.recordCorroboratedLedgerBranches(h.db, [
                {
                    ...branch,
                    txnCount: 99,
                    firstCorroboratedAt: new Date('2026-01-01T00:00:02.000Z'),
                },
            ]);

            const persisted = firstRow(await h.db.select().from(ledgerBranch));
            expect(persisted.txnCount).toBe(3);
            expect(persisted.firstCorroboratedAt.toISOString()).toBe('2026-01-01T00:00:02.000Z');
            expect(await h.db.select().from(ledger)).toEqual([
                expect.objectContaining({
                    ledgerIndex: 5,
                    ledgerHash: 'A'.repeat(64),
                    txnCount: 3,
                    branchCount: 1,
                    forkDetected: false,
                }),
            ]);
            expect(await h.db.select().from(ledgerFork)).toHaveLength(0);
        });

        it('deduplicates one branch in-batch while retaining its earliest corroboration', async () => {
            const branch = {
                ledgerIndex: ledgerIndex(5),
                closeTime: new Date('2026-01-01T00:00:01.000Z'),
                ledgerHash: ledgerHash('A'.repeat(64)),
                txnCount: 3,
                firstCorroboratedAt: new Date('2026-01-01T00:00:04.000Z'),
            };

            await ledgers.recordCorroboratedLedgerBranches(h.db, [
                branch,
                {
                    ...branch,
                    txnCount: 99,
                    firstCorroboratedAt: new Date('2026-01-01T00:00:02.000Z'),
                },
            ]);

            expect(await h.db.select().from(ledgerBranch)).toEqual([
                expect.objectContaining({
                    txnCount: 3,
                    firstCorroboratedAt: new Date('2026-01-01T00:00:02.000Z'),
                }),
            ]);
        });

        it('derives the same unresolved fork summary in both branch input orders', async () => {
            for (const [numericIndex, reverse] of [
                [5, false],
                [6, true],
            ] as const) {
                const branches = [
                    {
                        ledgerIndex: ledgerIndex(numericIndex),
                        closeTime: new Date('2026-01-01T00:00:01.000Z'),
                        ledgerHash: ledgerHash('A'.repeat(64)),
                        txnCount: 3,
                        firstCorroboratedAt: new Date('2026-01-01T00:00:03.000Z'),
                    },
                    {
                        ledgerIndex: ledgerIndex(numericIndex),
                        closeTime: new Date('2026-01-01T00:00:02.000Z'),
                        ledgerHash: ledgerHash('B'.repeat(64)),
                        txnCount: 4,
                        firstCorroboratedAt: new Date('2026-01-01T00:00:04.000Z'),
                    },
                ];
                await ledgers.recordCorroboratedLedgerBranches(h.db, reverse ? branches.reverse() : branches);
            }

            const summaries = await h.db.select().from(ledger).orderBy(ledger.ledgerIndex);
            expect(summaries).toEqual([
                {
                    ledgerIndex: 5,
                    closeTime: null,
                    ledgerHash: null,
                    txnCount: null,
                    firstCorroboratedAt: null,
                    branchCount: 2,
                    forkDetected: true,
                },
                {
                    ledgerIndex: 6,
                    closeTime: null,
                    ledgerHash: null,
                    txnCount: null,
                    firstCorroboratedAt: null,
                    branchCount: 2,
                    forkDetected: true,
                },
            ]);
            expect(
                (await h.db.select().from(ledgerFork).orderBy(ledgerFork.ledgerIndex, ledgerFork.ledgerHash)).map(
                    (row) => [row.ledgerIndex, row.ledgerHash, row.branchCount],
                ),
            ).toEqual([
                [5, 'A'.repeat(64), 2],
                [5, 'B'.repeat(64), 2],
                [6, 'A'.repeat(64), 2],
                [6, 'B'.repeat(64), 2],
            ]);
        });

        it('retains concurrent branches without selecting a winner', async () => {
            const branchA = {
                ledgerIndex: ledgerIndex(5),
                closeTime: new Date('2026-01-01T00:00:01.000Z'),
                ledgerHash: ledgerHash('A'.repeat(64)),
                txnCount: 3,
                firstCorroboratedAt: new Date('2026-01-01T00:00:03.000Z'),
            };
            const branchB = {
                ledgerIndex: ledgerIndex(5),
                closeTime: new Date('2026-01-01T00:00:02.000Z'),
                ledgerHash: ledgerHash('B'.repeat(64)),
                txnCount: 4,
                firstCorroboratedAt: new Date('2026-01-01T00:00:04.000Z'),
            };

            await Promise.all([
                ledgers.recordCorroboratedLedgerBranches(h.db, [branchA]),
                ledgers.recordCorroboratedLedgerBranches(h.db, [branchB]),
            ]);

            expect(await h.db.select().from(ledgerBranch)).toHaveLength(2);
            expect(await h.db.select().from(ledger)).toEqual([
                expect.objectContaining({
                    ledgerIndex: 5,
                    ledgerHash: null,
                    branchCount: 2,
                    forkDetected: true,
                }),
            ]);
        });

        it('converges concurrent exact replays to the earliest corroboration', async () => {
            const branch = {
                ledgerIndex: ledgerIndex(5),
                closeTime: new Date('2026-01-01T00:00:01.000Z'),
                ledgerHash: ledgerHash('A'.repeat(64)),
                txnCount: 3,
                firstCorroboratedAt: new Date('2026-01-01T00:00:04.000Z'),
            };

            await Promise.all([
                ledgers.recordCorroboratedLedgerBranches(h.db, [branch]),
                ledgers.recordCorroboratedLedgerBranches(h.db, [
                    { ...branch, firstCorroboratedAt: new Date('2026-01-01T00:00:02.000Z') },
                ]),
            ]);

            expect(await h.db.select().from(ledgerBranch)).toEqual([
                expect.objectContaining({ firstCorroboratedAt: new Date('2026-01-01T00:00:02.000Z') }),
            ]);
        });

        it('rolls back every branch when one row in the insert is invalid', async () => {
            const valid = {
                ledgerIndex: ledgerIndex(5),
                closeTime: new Date('2026-01-01T00:00:01.000Z'),
                ledgerHash: ledgerHash('A'.repeat(64)),
                txnCount: 3,
                firstCorroboratedAt: new Date('2026-01-01T00:00:03.000Z'),
            };
            const invalid = {
                ledgerIndex: ledgerIndex(5),
                closeTime: new Date('2026-01-01T00:00:02.000Z'),
                ledgerHash: ledgerHash('B'.repeat(64)),
                txnCount: -1,
                firstCorroboratedAt: new Date('2026-01-01T00:00:04.000Z'),
            };

            await expectRejectsWithCode(ledgers.recordCorroboratedLedgerBranches(h.db, [valid, invalid]), '23514');

            expect(await h.db.select().from(ledgerBranch)).toHaveLength(0);
            expect(await h.db.select().from(ledger)).toHaveLength(0);
        });
    });

    describe('domain changelog appenders', () => {
        it('recordAmendmentVoteObservations chunks a large ballot into entry inserts and replays idempotently', async () => {
            const amendmentIds = Array.from({ length: 65_536 }, (_, index) => amendmentId(amendmentHex(index + 1)));
            const set = {
                validatorMasterKey: validatorKey(validatorIdA),
                flagLedgerIndex: ledgerIndex(256),
                changedAt: new Date('2026-01-01T00:00:00.000Z'),
                amendmentIds,
            };

            await amendments.recordAmendmentVoteObservations(h.db, [set]);
            await amendments.recordAmendmentVoteObservations(h.db, [set]);

            const amendmentCount = await h.db.execute(sql`select count(*)::int as count from amendment`);
            const headerCount = await h.db.execute(sql`select count(*)::int as count from amendment_vote`);
            const entryCount = await h.db.execute(sql`select count(*)::int as count from amendment_vote_entry`);
            // One complete ballot header, one interned amendment and one yes entry per id, unchanged on
            // replay: the 65,536 entries exceed the bind-parameter cap and must land across chunks.
            expect(amendmentCount.rows).toEqual([{ count: 65_536 }]);
            expect(headerCount.rows).toEqual([{ count: 1 }]);
            expect(entryCount.rows).toEqual([{ count: 65_536 }]);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        }, 120_000);

        it('recordAmendmentVoteObservations rolls back the header and its entries when a later chunk fails', async () => {
            const validIds = Array.from({ length: 65_535 }, (_, index) => amendmentId(amendmentHex(index + 1)));
            const invalidId = 'z'.repeat(64) as unknown as ReturnType<typeof amendmentId>;

            await expectRejectsWithCode(
                amendments.recordAmendmentVoteObservations(h.db, [
                    {
                        validatorMasterKey: validatorKey(validatorIdA),
                        flagLedgerIndex: ledgerIndex(256),
                        changedAt: new Date('2026-01-01T00:00:00.000Z'),
                        amendmentIds: [...validIds, invalidId],
                    },
                ]),
                '23514',
            );

            expect(await h.db.select().from(validator)).toHaveLength(0);
            expect(await h.db.select().from(amendment)).toHaveLength(0);
            expect(await h.db.select().from(amendmentVote)).toHaveLength(0);
            expect(await h.db.select().from(amendmentVoteEntry)).toHaveLength(0);
        }, 120_000);

        it('recordAmendmentVoteObservations records one ballot conflict for a later contradictory set', async () => {
            const amendmentIds = Array.from({ length: 11_000 }, (_, index) => amendmentId(amendmentHex(index + 1)));
            const validatorMasterKey = validatorKey(validatorIdA);
            const flagLedgerIndex = ledgerIndex(256);

            await amendments.recordAmendmentVoteObservations(h.db, [
                {
                    validatorMasterKey,
                    flagLedgerIndex,
                    changedAt: new Date('2026-01-01T00:00:00.000Z'),
                    amendmentIds,
                },
            ]);
            await amendments.recordAmendmentVoteObservations(h.db, [
                {
                    validatorMasterKey,
                    flagLedgerIndex,
                    changedAt: new Date('2026-01-01T00:00:01.000Z'),
                    amendmentIds: [],
                },
            ]);

            const headerCount = await h.db.execute(sql`select count(*)::int as count from amendment_vote`);
            const entryCount = await h.db.execute(sql`select count(*)::int as count from amendment_vote_entry`);
            const conflictCount = await h.db.execute(sql`
                    select count(*)::int as count
                    from collector_event
                    where reason = 'amendment_vote_conflict'
                `);
            // The contradictory empty set at the same flag is one ballot-level conflict, not one per
            // amendment. First evidence wins, so the original 11,000 yes entries stay.
            expect(headerCount.rows).toEqual([{ count: 1 }]);
            expect(entryCount.rows).toEqual([{ count: 11_000 }]);
            expect(conflictCount.rows).toEqual([{ count: 1 }]);
        }, 120_000);

        it('recordAmendmentVoteObservations is idempotent on exact set replay', async () => {
            const set = {
                validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                flagLedgerIndex: ledgerIndex(256),
                changedAt: new Date('2026-01-01T00:00:00.000Z'),
                amendmentIds: [amendmentId(amendmentIdA)],
            };
            await amendments.recordAmendmentVoteObservations(h.db, [set]);
            await amendments.recordAmendmentVoteObservations(h.db, [set]);
            expect(await h.db.select().from(amendmentVote)).toHaveLength(1);
            expect(await h.db.select().from(amendmentVoteEntry)).toHaveLength(1);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('recordAmendmentVoteObservations keeps both ballots when one changedAt spans two flag ledgers', async () => {
            const key = validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf');
            const changedAt = new Date('2026-01-01T00:00:00.000Z');
            // A yes ballot at flag 256 then an empty ballot at flag 512 both carry the same changedAt.
            // The flag ledger is the header identity now, so both headers survive instead of colliding.
            await amendments.recordAmendmentVoteObservations(h.db, [
                {
                    validatorMasterKey: key,
                    flagLedgerIndex: ledgerIndex(256),
                    changedAt,
                    amendmentIds: [amendmentId(amendmentIdA)],
                },
                {
                    validatorMasterKey: key,
                    flagLedgerIndex: ledgerIndex(512),
                    changedAt,
                    amendmentIds: [],
                },
            ]);
            const headers = await h.db.select().from(amendmentVote).orderBy(amendmentVote.flagLedgerIndex);
            expect(headers.map((r) => r.flagLedgerIndex)).toEqual([256, 512]);
            const entries = await h.db.select().from(amendmentVoteEntry);
            expect(entries.map((r) => [r.flagLedgerIndex, r.amendmentId])).toEqual([[256, amendmentIdA]]);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('recordAmendmentVoteObservations rolls back the validator anchor when the amendment write fails', async () => {
            // A non-upper-hex amendment id violates the amendment_id_upper_hex check (23514) at the
            // amendment-id insert, which runs after the validator anchor insert in the same
            // transaction. The anchor must roll back with it, leaving no partial state.
            const badAmendmentId = 'z'.repeat(64) as unknown as ReturnType<typeof amendmentId>;
            await expectRejectsWithCode(
                amendments.recordAmendmentVoteObservations(h.db, [
                    {
                        validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                        flagLedgerIndex: ledgerIndex(256),
                        changedAt: new Date('2026-01-01T00:00:00.000Z'),
                        amendmentIds: [badAmendmentId],
                    },
                ]),
                '23514',
            );

            expect(await h.db.select().from(validator)).toHaveLength(0);
            expect(await h.db.select().from(amendment)).toHaveLength(0);
            expect(await h.db.select().from(amendmentVote)).toHaveLength(0);
            expect(await h.db.select().from(amendmentVoteEntry)).toHaveLength(0);
        });

        it('recordAmendmentVoteObservations records a same-flag ballot conflict, first evidence wins', async () => {
            await amendments.recordAmendmentVoteObservations(h.db, [
                {
                    validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                    flagLedgerIndex: ledgerIndex(256),
                    changedAt: new Date('2026-01-01T00:00:00.000Z'),
                    amendmentIds: [amendmentId(amendmentIdA)],
                },
            ]);

            await amendments.recordAmendmentVoteObservations(h.db, [
                {
                    validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                    flagLedgerIndex: ledgerIndex(256),
                    changedAt: new Date('2026-01-01T00:00:01.000Z'),
                    amendmentIds: [],
                },
            ]);
            // First evidence wins: the original yes ballot stays and the contradictory empty set is only
            // a conflict event, never a rewrite of the header or its entry.
            expect(await h.db.select().from(amendmentVote)).toHaveLength(1);
            const entries = await h.db.select().from(amendmentVoteEntry);
            expect(entries.map((r) => r.amendmentId)).toEqual([amendmentIdA]);
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('amendment_vote_conflict');
        });

        it('recordAmendmentVoteObservations records an in-batch same-flag ballot conflict', async () => {
            await amendments.recordAmendmentVoteObservations(h.db, [
                {
                    validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                    flagLedgerIndex: ledgerIndex(256),
                    changedAt: new Date('2026-01-01T00:00:00.000Z'),
                    amendmentIds: [amendmentId(amendmentIdA)],
                },
                {
                    validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                    flagLedgerIndex: ledgerIndex(256),
                    changedAt: new Date('2026-01-01T00:00:01.000Z'),
                    amendmentIds: [],
                },
            ]);
            expect(await h.db.select().from(amendmentVote)).toHaveLength(1);
            const entries = await h.db.select().from(amendmentVoteEntry);
            expect(entries.map((r) => r.amendmentId)).toEqual([amendmentIdA]);
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('amendment_vote_conflict');
        });

        it('recordAmendmentVoteObservations records yes, observed no, yes as three complete ballots', async () => {
            const base = {
                validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                amendmentIds: [amendmentId(amendmentIdA)],
            };
            await amendments.recordAmendmentVoteObservations(h.db, [
                { ...base, flagLedgerIndex: ledgerIndex(256), changedAt: new Date('2026-01-01T00:00:00.000Z') },
                {
                    validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                    flagLedgerIndex: ledgerIndex(512),
                    changedAt: new Date('2026-01-02T00:00:00.000Z'),
                    amendmentIds: [],
                },
                { ...base, flagLedgerIndex: ledgerIndex(768), changedAt: new Date('2026-01-03T00:00:00.000Z') },
            ]);
            // Three headers: the middle empty ballot is a durable header with zero entries; yes entries
            // exist only at flags 256 and 768.
            const headers = await h.db.select().from(amendmentVote).orderBy(amendmentVote.flagLedgerIndex);
            expect(headers.map((r) => r.flagLedgerIndex)).toEqual([256, 512, 768]);
            const entries = await h.db.select().from(amendmentVoteEntry).orderBy(amendmentVoteEntry.flagLedgerIndex);
            expect(entries.map((r) => [r.flagLedgerIndex, r.amendmentId])).toEqual([
                [256, amendmentIdA],
                [768, amendmentIdA],
            ]);
        });

        it('recordAmendmentVoteObservations persists a later empty header when a validator stops voting', async () => {
            const key = validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf');
            // The prior yes lands in its own batch, so the empty ballot must be derived from the
            // persisted latest ballot, not in-batch memory. This is the "validator stopped voting" path:
            // rippled omits Amendments, the converter emits an empty set, and a new empty header lands.
            await amendments.recordAmendmentVoteObservations(h.db, [
                {
                    validatorMasterKey: key,
                    flagLedgerIndex: ledgerIndex(256),
                    changedAt: new Date('2026-01-01T00:00:00.000Z'),
                    amendmentIds: [amendmentId(amendmentIdA)],
                },
            ]);
            await amendments.recordAmendmentVoteObservations(h.db, [
                {
                    validatorMasterKey: key,
                    flagLedgerIndex: ledgerIndex(512),
                    changedAt: new Date('2026-01-02T00:00:00.000Z'),
                    amendmentIds: [],
                },
            ]);
            const headers = await h.db.select().from(amendmentVote).orderBy(amendmentVote.flagLedgerIndex);
            expect(headers.map((r) => r.flagLedgerIndex)).toEqual([256, 512]);
            const entries = await h.db.select().from(amendmentVoteEntry);
            // The later empty ballot has zero entries; the earlier yes entry is untouched.
            expect(entries.map((r) => [r.flagLedgerIndex, r.amendmentId])).toEqual([[256, amendmentIdA]]);
        });

        it('recordAmendmentVoteObservations suppresses an unchanged ballot across flag ledgers', async () => {
            const base = {
                validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                amendmentIds: [amendmentId(amendmentIdA)],
            };
            await amendments.recordAmendmentVoteObservations(h.db, [
                { ...base, flagLedgerIndex: ledgerIndex(256), changedAt: new Date('2026-01-01T00:00:00.000Z') },
            ]);
            await amendments.recordAmendmentVoteObservations(h.db, [
                { ...base, flagLedgerIndex: ledgerIndex(512), changedAt: new Date('2026-01-02T00:00:00.000Z') },
            ]);
            const headers = await h.db.select().from(amendmentVote);
            expect(headers).toHaveLength(1);
            expect(firstRow(headers).flagLedgerIndex).toBe(256);
            expect(await h.db.select().from(amendmentVoteEntry)).toHaveLength(1);
        });

        it('recordAmendmentVoteObservations ignores stale sets behind the latest evidence', async () => {
            const base = {
                validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                amendmentIds: [amendmentId(amendmentIdA)],
            };
            await amendments.recordAmendmentVoteObservations(h.db, [
                { ...base, flagLedgerIndex: ledgerIndex(512), changedAt: new Date('2026-01-02T00:00:00.000Z') },
            ]);
            await amendments.recordAmendmentVoteObservations(h.db, [
                {
                    validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                    flagLedgerIndex: ledgerIndex(256),
                    changedAt: new Date('2026-01-01T00:00:00.000Z'),
                    amendmentIds: [],
                },
            ]);
            const headers = await h.db.select().from(amendmentVote);
            expect(headers).toHaveLength(1);
            expect(firstRow(headers).flagLedgerIndex).toBe(512);
            const entries = await h.db.select().from(amendmentVoteEntry);
            expect(entries.map((r) => [r.flagLedgerIndex, r.amendmentId])).toEqual([[512, amendmentIdA]]);
        });

        it('appendAmendmentStatus records enabled as changelog rows', async () => {
            await amendments.insertAmendmentIds(h.db, [amendmentIdA]);
            await amendments.appendAmendmentStatus(h.db, [
                {
                    amendmentId: amendmentIdA,
                    changedAt: new Date('2026-01-01T00:00:00.000Z'),
                    enabled: false,
                },
                {
                    amendmentId: amendmentIdA,
                    changedAt: new Date('2026-01-02T00:00:00.000Z'),
                    enabled: true,
                },
            ]);
            const rows = await h.db.select().from(amendmentStatus).orderBy(amendmentStatus.changedAt);
            expect(rows.map((row) => row.enabled)).toEqual([false, true]);
        });

        it('recordFeatureSnapshot interns all ids and appends one baseline status row per amendment', async () => {
            const observedAt = new Date('2026-02-01T00:00:00.000Z');
            const features = Array.from({ length: 36 }, (_, index) =>
                amendmentFeature(amendmentHex(index + 1), {
                    name: index % 3 === 0 ? null : `Feature ${index + 1}`,
                    enabled: index % 5 === 0,
                }),
            );

            await amendments.recordFeatureSnapshot(h.db, featureSnapshot(features, observedAt));

            expect(await h.db.select().from(amendment)).toHaveLength(36);
            const rows = await h.db.select().from(amendmentStatus).orderBy(amendmentStatus.amendmentId);
            expect(rows).toHaveLength(36);
            expect(rows.every((row) => row.changedAt.toISOString() === observedAt.toISOString())).toBe(true);
            expect(rows.map((row) => row.enabled)).toEqual(features.map((entry) => entry.enabled));
        });

        it('recordFeatureSnapshot appends zero rows for an unchanged second refresh', async () => {
            const features = [
                amendmentFeature(amendmentIdA, { enabled: false }),
                amendmentFeature(amendmentHex(2), { enabled: true }),
            ];

            await amendments.recordFeatureSnapshot(
                h.db,
                featureSnapshot(features, new Date('2026-02-01T00:00:00.000Z')),
            );
            await amendments.recordFeatureSnapshot(
                h.db,
                featureSnapshot(features, new Date('2026-02-01T00:05:00.000Z')),
            );

            expect(await h.db.select().from(amendmentStatus)).toHaveLength(2);
        });

        it('recordFeatureSnapshot appends exactly one row for an enabled flip', async () => {
            const idB = amendmentHex(2);
            await amendments.recordFeatureSnapshot(
                h.db,
                featureSnapshot(
                    [amendmentFeature(amendmentIdA, { enabled: false }), amendmentFeature(idB, { enabled: false })],
                    new Date('2026-02-01T00:00:00.000Z'),
                ),
            );

            await amendments.recordFeatureSnapshot(
                h.db,
                featureSnapshot(
                    [amendmentFeature(amendmentIdA, { enabled: true }), amendmentFeature(idB, { enabled: false })],
                    new Date('2026-02-01T00:05:00.000Z'),
                ),
            );

            const rows = await h.db.select().from(amendmentStatus).orderBy(amendmentStatus.amendmentId);
            expect(rows).toHaveLength(3);
            expect(rows.filter((row) => row.amendmentId === amendmentIdA).map((row) => row.enabled)).toEqual([
                false,
                true,
            ]);
            expect(rows.filter((row) => row.amendmentId === idB)).toHaveLength(1);
        });

        it('recordFeatureSnapshot does not let a null-name reply clobber an existing amendment name', async () => {
            await amendments.recordFeatureSnapshot(
                h.db,
                featureSnapshot([amendmentFeature(amendmentIdA, { name: 'Known Feature' })]),
            );
            await amendments.recordFeatureSnapshot(
                h.db,
                featureSnapshot(
                    [amendmentFeature(amendmentIdA, { name: null, enabled: true })],
                    new Date('2026-02-01T00:05:00.000Z'),
                ),
            );

            const row = firstRow(await h.db.select().from(amendment).where(eq(amendment.amendmentId, amendmentIdA)));
            expect(row.name).toBe('Known Feature');
        });

        it('recordFeatureSnapshot enriches a vote-interned amendment and adds its first status row', async () => {
            await amendments.insertAmendmentIds(h.db, [amendmentIdA]);

            await amendments.recordFeatureSnapshot(
                h.db,
                featureSnapshot([amendmentFeature(amendmentIdA, { name: 'Feature From Reply', enabled: true })]),
            );

            const amendmentRow = firstRow(
                await h.db.select().from(amendment).where(eq(amendment.amendmentId, amendmentIdA)),
            );
            expect(amendmentRow.name).toBe('Feature From Reply');
            const statusRow = firstRow(await h.db.select().from(amendmentStatus));
            expect(statusRow.enabled).toBe(true);
        });

        it('recordFeatureSnapshot absorbs same-changedAt replay through the status primary key', async () => {
            const observedAt = new Date('2026-02-01T00:00:00.000Z');
            await amendments.recordFeatureSnapshot(
                h.db,
                featureSnapshot([amendmentFeature(amendmentIdA, { enabled: false })], observedAt),
            );
            await amendments.recordFeatureSnapshot(
                h.db,
                featureSnapshot([amendmentFeature(amendmentIdA, { enabled: true })], observedAt),
            );

            const rows = await h.db.select().from(amendmentStatus);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).enabled).toBe(false);
        });

        it('recordFeatureSnapshot rolls back amendment upserts when status append fails', async () => {
            await expectRejectsWithCode(
                amendments.recordFeatureSnapshot(h.db, {
                    observedAt: null as unknown as Date,
                    amendments: [amendmentFeature(amendmentIdA)],
                }),
                '23502',
            );

            expect(await h.db.select().from(amendment)).toHaveLength(0);
            expect(await h.db.select().from(amendmentStatus)).toHaveLength(0);
        });

        // Real canonical validator signing keys for manifest conflict fixtures. A persisted non-null
        // signing key must parse at the boundary, so these replace placeholder strings; 'n94Dw...' sorts
        // canonically ahead of 'n9Jqf...', which pins the evidence tie-break winner.
        const earlierSigningKey = 'n94DwExqkZmG313EigtAftFsLbQmEig4bTqmZo6A3j4PZorfLkBT';
        const laterSigningKey = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc';

        it('appendManifests stores a revocation manifest with a null signing key', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await manifests.appendManifests(h.db, [
                { masterKey: 'V1', seq: 4294967295, observedAt: new Date(), signingKey: null, revoked: true },
            ]);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).signingKey).toBeNull();
            expect(firstRow(rows).revoked).toBe(true);
        });

        it('appendManifests rejects a corrupt non-null persisted signing key instead of reading it as a revocation', async () => {
            // Only a persisted SQL null is revocation evidence. A non-null signing key the observer wrote
            // must be canonical, so a corrupt one is an impossible state: the boundary parser throws rather
            // than silently degrading it to a null key and mis-arbitrating the conflict.
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await h.db
                .insert(manifest)
                .values({ masterKey: 'V1', seq: 1, observedAt: new Date(), signingKey: 'corrupt-signing-key', revoked: false });

            // A conflicting candidate forces the merge to read the persisted evidence at the boundary.
            await expect(
                manifests.appendManifests(h.db, [
                    { masterKey: 'V1', seq: 1, observedAt: new Date(), signingKey: earlierSigningKey, revoked: false },
                ]),
            ).rejects.toThrow('canonical base58 validator public');
        });

        it('appendManifests replays an exact row when revoked uses its database default', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            const row = { masterKey: 'V1', seq: 1, observedAt: new Date(), signingKey: 'SK' };

            const inserted = await manifests.appendManifests(h.db, [row]);
            const replayed = await manifests.appendManifests(h.db, [row]);

            expect(inserted).toEqual({ accepted: [row], conflicted: [] });
            expect(replayed).toEqual({ accepted: [row], conflicted: [] });
            expect(await h.db.select().from(manifest)).toHaveLength(1);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('appendManifests replays exact rows and records conflicting sequence evidence', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            const row = { masterKey: 'V1', seq: 1, observedAt: new Date(), signingKey: earlierSigningKey, revoked: false };
            await manifests.appendManifests(h.db, [row]);
            await manifests.appendManifests(h.db, [row]);

            await manifests.appendManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: new Date(), signingKey: laterSigningKey, revoked: false },
            ]);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).signingKey).toBe(earlierSigningKey);
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('manifest_conflict');
        });

        it('appendManifests folds same-batch duplicates instead of failing the multi-row upsert', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            const streamCopy = {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date(),
                signingKey: 'SK',
                revoked: false,
                manifestHex: null,
            };
            const backfillCopy = {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date(),
                signingKey: 'SK',
                revoked: false,
                manifestHex: 'AB',
            };

            await manifests.appendManifests(h.db, [streamCopy, backfillCopy]);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).manifestHex).toBe('AB');
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('appendManifests lets verified evidence supersede a persisted unverified claim', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await manifests.appendManifests(h.db, [
                {
                    masterKey: 'V1',
                    seq: 1,
                    observedAt: new Date(),
                    signingKey: laterSigningKey,
                    revoked: false,
                    manifestHex: null,
                },
            ]);

            await manifests.appendManifests(h.db, [
                {
                    masterKey: 'V1',
                    seq: 1,
                    observedAt: new Date(),
                    signingKey: earlierSigningKey,
                    domain: 'example.com',
                    revoked: false,
                    manifestHex: 'AB',
                },
            ]);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).signingKey).toBe(earlierSigningKey);
            expect(firstRow(rows).domain).toBe('example.com');
            expect(firstRow(rows).manifestHex).toBe('AB');
            // The superseded FORGED claim is displaced, so its sighting leaves as a conflict event.
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('manifest_conflict');
        });

        it('appendManifests keeps verified evidence when a conflicting unverified claim arrives later', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await manifests.appendManifests(h.db, [
                {
                    masterKey: 'V1',
                    seq: 1,
                    observedAt: new Date(),
                    signingKey: earlierSigningKey,
                    revoked: false,
                    manifestHex: 'AB',
                },
            ]);

            await manifests.appendManifests(h.db, [
                {
                    masterKey: 'V1',
                    seq: 1,
                    observedAt: new Date(),
                    signingKey: laterSigningKey,
                    revoked: false,
                    manifestHex: null,
                },
            ]);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).signingKey).toBe(earlierSigningKey);
            expect(firstRow(rows).manifestHex).toBe('AB');
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('manifest_conflict');
        });

        it('appendManifests records conflicts for superseded in-batch unverified claims', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            const claim = { masterKey: 'V1', seq: 1, observedAt: new Date(), signingKey: laterSigningKey, revoked: false };
            const claimReplay = { ...claim };
            const verified = {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date(),
                signingKey: earlierSigningKey,
                revoked: false,
                manifestHex: 'AB',
            };

            const result = await manifests.appendManifests(h.db, [claim, claimReplay, verified]);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).signingKey).toBe(earlierSigningKey);
            expect(firstRow(rows).manifestHex).toBe('AB');
            expect(result.accepted).toEqual([verified]);
            // Both losing inputs stay in the returned split, but claim and its exact replay are the same
            // sighting, so they collapse to one recorded conflict event.
            expect(result.conflicted).toEqual([claim, claimReplay]);
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(events.every((event) => event.reason === 'manifest_conflict')).toBe(true);
        });

        it('appendManifests records one conflict when a replayed persisted row is displaced by an earlier candidate', async () => {
            // 'n94a...' sorts canonically ahead of 'n9Jq...', so the earlier candidate wins the fold and
            // displaces the persisted row whether or not a replay of that row rides along.
            const winningKey = 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb';
            const persistedKey = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc';
            const observedAt = new Date('2026-01-01T00:00:00.000Z');
            const persisted = {
                masterKey: 'V1',
                seq: 1,
                observedAt,
                signingKey: persistedKey,
                revoked: false,
                manifestHex: null,
            };
            const earlier = { ...persisted, signingKey: winningKey };
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: observedAt }]);
            await manifests.appendManifests(h.db, [persisted]);

            // The exact replay lands in conflicted and the persisted row it mirrors is displaced by the
            // earlier candidate. Both point at the same sighting, so exactly one conflict event is written.
            const replay = { ...persisted };
            const result = await manifests.appendManifests(h.db, [replay, earlier]);

            expect(result.accepted).toEqual([earlier]);
            expect(result.conflicted).toEqual([replay]);
            expect(firstRow(await h.db.select().from(manifest)).signingKey).toBe(winningKey);
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('manifest_conflict');
            expect(firstRow(events).observedAt).toEqual(observedAt);
        });

        it('appendManifests keeps distinct conflict sightings as separate events', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            const verified = {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date('2026-01-03T00:00:00.000Z'),
                signingKey: earlierSigningKey,
                revoked: false,
                manifestHex: 'AB',
            };
            // Same evidence, distinct observation times: the sighting key includes observedAt, so neither
            // collapses into the other.
            const claimEarly = {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date('2026-01-01T00:00:00.000Z'),
                signingKey: laterSigningKey,
                revoked: false,
                manifestHex: null,
            };
            const claimLate = { ...claimEarly, observedAt: new Date('2026-01-02T00:00:00.000Z') };

            const result = await manifests.appendManifests(h.db, [claimEarly, claimLate, verified]);

            expect(result.accepted).toEqual([verified]);
            expect(result.conflicted).toEqual([claimEarly, claimLate]);
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(2);
            expect(new Set(events.map((event) => event.observedAt.getTime()))).toEqual(
                new Set([claimEarly.observedAt.getTime(), claimLate.observedAt.getTime()]),
            );
        });

        it('appendManifests keeps a null-domain and an empty-domain conflict sighting as separate events', async () => {
            // Two losing claims that agree on every field except domain (SQL null versus empty string) are
            // distinct sightings. The conflict-sighting key serializes domain unambiguously, so null never
            // collides with '' and each claim records its own conflict event instead of collapsing to one.
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            const observedAt = new Date('2026-01-01T00:00:00.000Z');
            const nullDomainClaim = {
                masterKey: 'V1',
                seq: 1,
                observedAt,
                signingKey: earlierSigningKey,
                domain: null,
                revoked: false,
                manifestHex: null,
            };
            const emptyDomainClaim = { ...nullDomainClaim, domain: '' };
            const verified = {
                masterKey: 'V1',
                seq: 1,
                observedAt,
                signingKey: earlierSigningKey,
                domain: 'example.com',
                revoked: false,
                manifestHex: 'AB',
            };

            const result = await manifests.appendManifests(h.db, [nullDomainClaim, emptyDomainClaim, verified]);

            expect(result.accepted).toEqual([verified]);
            expect(result.conflicted).toEqual([nullDomainClaim, emptyDomainClaim]);
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(2);
        });

        it('appendManifests resolves divergent in-batch evidence independently of input order', async () => {
            const exact = {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date('2026-01-01T00:00:00.000Z'),
                signingKey: earlierSigningKey,
                revoked: false,
                manifestHex: 'AA',
            };
            const divergent = {
                ...exact,
                observedAt: new Date('2026-01-02T00:00:00.000Z'),
                signingKey: laterSigningKey,
                manifestHex: 'BB',
            };

            for (const candidates of [
                [divergent, exact],
                [exact, divergent],
            ]) {
                await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: exact.observedAt }]);
                await manifests.appendManifests(h.db, [exact]);

                const result = await manifests.appendManifests(h.db, candidates);

                expect(result.accepted).toEqual([exact]);
                expect(result.conflicted).toEqual([divergent]);
                expect(firstRow(await h.db.select().from(manifest)).signingKey).toBe(earlierSigningKey);
                const events = await h.db.select().from(collectorEvent);
                expect(events).toHaveLength(1);
                expect(firstRow(events).reason).toBe('manifest_conflict');
                expect(firstRow(events).observedAt).toEqual(divergent.observedAt);
                await truncateAll(h.db);
            }
        });

        it('appendManifests chooses the same in-batch winner without a persisted row in both input orders', async () => {
            // The comparator parses persisted signing keys at the boundary, so the tie-break runs over
            // canonical keys: 'n94a...' sorts ahead of 'n9Jq...' and wins whichever order it arrives in.
            const preferredKey = 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb';
            const divergentKey = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc';
            const preferred = {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date('2026-01-01T00:00:00.000Z'),
                signingKey: preferredKey,
                revoked: false,
            };
            const divergent = {
                ...preferred,
                observedAt: new Date('2026-01-02T00:00:00.000Z'),
                signingKey: divergentKey,
            };

            for (const candidates of [
                [divergent, preferred],
                [preferred, divergent],
            ]) {
                await validators.insertValidatorIdentities(h.db, [
                    { masterKey: 'V1', firstSeen: preferred.observedAt },
                ]);

                const result = await manifests.appendManifests(h.db, candidates);

                expect(result.accepted).toEqual([preferred]);
                expect(result.conflicted).toEqual([divergent]);
                expect(firstRow(await h.db.select().from(manifest)).signingKey).toBe(preferredKey);
                expect(await h.db.select().from(collectorEvent)).toHaveLength(1);
                await truncateAll(h.db);
            }
        });

        it('appendManifests preserves verified supersede classification in both input orders', async () => {
            const claim = {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date('2026-01-01T00:00:00.000Z'),
                signingKey: laterSigningKey,
                revoked: false,
                manifestHex: null,
            };
            const verified = {
                ...claim,
                observedAt: new Date('2026-01-02T00:00:00.000Z'),
                signingKey: earlierSigningKey,
                manifestHex: 'AA',
            };

            for (const candidates of [
                [claim, verified],
                [verified, claim],
            ]) {
                await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: claim.observedAt }]);

                const result = await manifests.appendManifests(h.db, candidates);

                expect(result.accepted).toEqual([verified]);
                expect(result.conflicted).toEqual([claim]);
                expect(firstRow(await h.db.select().from(manifest)).signingKey).toBe(earlierSigningKey);
                expect(await h.db.select().from(collectorEvent)).toHaveLength(1);
                await truncateAll(h.db);
            }
        });

        it('appendManifests keeps the earliest observed_at whether replays land in one batch or split', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-01-02T00:00:00.000Z');
            const at = (observedAt: Date) => ({
                masterKey: 'V1',
                seq: 1,
                observedAt,
                signingKey: 'SK',
                revoked: false,
                manifestHex: null,
            });
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);

            // One call: the fold keeps the earliest observed_at even when the later sighting is first.
            await manifests.appendManifests(h.db, [at(t2), at(t1)]);
            const oneCall = await h.db.select().from(manifest);
            expect(oneCall).toHaveLength(1);
            expect(firstRow(oneCall).observedAt).toEqual(t1);

            // Two calls, later sighting first: the persisted-row upsert must reach the same final row.
            await truncateAll(h.db);
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
            await manifests.appendManifests(h.db, [at(t2)]);
            await manifests.appendManifests(h.db, [at(t1)]);
            const twoCalls = await h.db.select().from(manifest);
            expect(twoCalls).toHaveLength(1);
            expect(firstRow(twoCalls).observedAt).toEqual(t1);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('appendManifests keeps the earliest observed_at when replays arrive earliest-first across batches', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-01-02T00:00:00.000Z');
            const at = (observedAt: Date) => ({
                masterKey: 'V1',
                seq: 1,
                observedAt,
                signingKey: 'SK',
                revoked: false,
                manifestHex: null,
            });
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
            await manifests.appendManifests(h.db, [at(t1)]);
            await manifests.appendManifests(h.db, [at(t2)]);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).observedAt).toEqual(t1);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('appendManifests adopts the verified evidence observed_at when it supersedes a persisted claim', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-01-02T00:00:00.000Z');
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
            await manifests.appendManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: t1, signingKey: laterSigningKey, revoked: false, manifestHex: null },
            ]);
            await manifests.appendManifests(h.db, [
                {
                    masterKey: 'V1',
                    seq: 1,
                    observedAt: t2,
                    signingKey: earlierSigningKey,
                    domain: 'example.com',
                    revoked: false,
                    manifestHex: 'AB',
                },
            ]);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).signingKey).toBe(earlierSigningKey);
            expect(firstRow(rows).manifestHex).toBe('AB');
            // The displaced claim's earlier timestamp leaves with the claim; the verified sighting stays.
            expect(firstRow(rows).observedAt).toEqual(t2);
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('manifest_conflict');
            expect(firstRow(events).observedAt).toEqual(t1);
        });

        it('appendManifests keeps the earliest observed_at for a blobless-then-verified replay whether folded or split', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-01-02T00:00:00.000Z');
            const claim = {
                masterKey: 'V1',
                seq: 1,
                observedAt: t1,
                signingKey: 'SK',
                revoked: false,
                manifestHex: null,
            };
            const verified = {
                masterKey: 'V1',
                seq: 1,
                observedAt: t2,
                signingKey: 'SK',
                revoked: false,
                manifestHex: 'AB',
            };
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);

            // One batch: the fold classifies matching-field evidence as a replay and keeps the earliest sighting.
            await manifests.appendManifests(h.db, [claim, verified]);
            const oneBatch = await h.db.select().from(manifest);
            expect(oneBatch).toHaveLength(1);
            expect(firstRow(oneBatch).manifestHex).toBe('AB');
            expect(firstRow(oneBatch).observedAt).toEqual(t1);

            // Split across two calls: the persisted-row upsert must reach the same final row (t1, not t2).
            await truncateAll(h.db);
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
            await manifests.appendManifests(h.db, [claim]);
            await manifests.appendManifests(h.db, [verified]);
            const split = await h.db.select().from(manifest);
            expect(split).toHaveLength(1);
            expect(firstRow(split).manifestHex).toBe('AB');
            expect(firstRow(split).observedAt).toEqual(t1);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('appendManifests adopts the verified observed_at for a diverging supersede whether folded or split', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-01-02T00:00:00.000Z');
            const claim = {
                masterKey: 'V1',
                seq: 1,
                observedAt: t1,
                signingKey: laterSigningKey,
                domain: 'forged.example',
                revoked: false,
                manifestHex: null,
            };
            const verified = {
                masterKey: 'V1',
                seq: 1,
                observedAt: t2,
                signingKey: earlierSigningKey,
                domain: 'example.com',
                revoked: false,
                manifestHex: 'AB',
            };
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);

            // One batch: the fold supersedes the diverging claim and the verified sighting rides in with it.
            await manifests.appendManifests(h.db, [claim, verified]);
            const oneBatch = await h.db.select().from(manifest);
            expect(oneBatch).toHaveLength(1);
            expect(firstRow(oneBatch).domain).toBe('example.com');
            expect(firstRow(oneBatch).observedAt).toEqual(t2);

            // Split across two calls: the persisted-row upsert supersedes with the same final row (t2).
            await truncateAll(h.db);
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
            await manifests.appendManifests(h.db, [claim]);
            await manifests.appendManifests(h.db, [verified]);
            const split = await h.db.select().from(manifest);
            expect(split).toHaveLength(1);
            expect(firstRow(split).domain).toBe('example.com');
            expect(firstRow(split).observedAt).toEqual(t2);
            const splitEvents = await h.db.select().from(collectorEvent);
            expect(splitEvents).toHaveLength(1);
            expect(firstRow(splitEvents).reason).toBe('manifest_conflict');
            expect(firstRow(splitEvents).observedAt).toEqual(t1);
        });

        it('appendManifests records a conflict for a concurrently committed claim displaced by verified evidence', async () => {
            const claim = {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date('2026-01-01T00:00:00.000Z'),
                signingKey: laterSigningKey,
                revoked: false,
                manifestHex: null,
            };
            const verified = {
                ...claim,
                observedAt: new Date('2026-01-02T00:00:00.000Z'),
                signingKey: earlierSigningKey,
                manifestHex: 'AA',
            };
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: claim.observedAt }]);
            const claimWritten = deferred();
            const releaseClaim = deferred();
            const claimTransaction = h.db.transaction(async (tx) => {
                await manifests.appendManifests(tx, [claim]);
                claimWritten.resolve();
                await releaseClaim.promise;
            });
            await claimWritten.promise;

            const verifiedWrite = manifests.appendManifests(h.db, [verified]);
            await waitForConcurrentLockWait(h.db);
            releaseClaim.resolve();
            await Promise.all([claimTransaction, verifiedWrite]);

            const row = firstRow(await h.db.select().from(manifest));
            expect(row.signingKey).toBe(earlierSigningKey);
            expect(row.manifestHex).toBe('AA');
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('manifest_conflict');
            expect(firstRow(events).observedAt).toEqual(claim.observedAt);
        });

        it('appendManifests records a conflict for the persisted claim displaced by a verified supersede', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-01-02T00:00:00.000Z');
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
            await manifests.appendManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: t1, signingKey: laterSigningKey, revoked: false, manifestHex: null },
            ]);
            await manifests.appendManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: t2, signingKey: earlierSigningKey, revoked: false, manifestHex: 'AA' },
            ]);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).signingKey).toBe(earlierSigningKey);
            expect(firstRow(rows).manifestHex).toBe('AA');
            // The displaced claim's sighting leaves with the claim, symmetric with foldManifestRows.
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('manifest_conflict');
            expect(firstRow(events).observedAt).toEqual(t1);
        });

        it('appendManifests emits no event when verified evidence just coalesces a blob into a matching claim', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-01-02T00:00:00.000Z');
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
            await manifests.appendManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: t1, signingKey: 'SK', revoked: false, manifestHex: null },
            ]);
            await manifests.appendManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: t2, signingKey: 'SK', revoked: false, manifestHex: 'AA' },
            ]);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).manifestHex).toBe('AA');
            expect(firstRow(rows).observedAt).toEqual(t1);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('appendManifests replaces a persisted verified row with a canonically earlier one across batches, both orders', async () => {
            // Two signature-verified manifests for the same (master, seq): validator equivocation. The
            // in-memory signing-key cache arbitrates this live with compareManifestCandidates, so
            // persistence must reach the same canonical winner across flushes or a restart would flip
            // attribution back. B sorts canonically ahead of A ('n94a...' < 'n9Jqf...'), so B is the
            // durable winner whichever flush it lands in.
            const masterKey = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
            const a = {
                masterKey,
                seq: 7,
                observedAt: new Date('2026-01-02T00:00:00.000Z'),
                signingKey: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
                domain: null,
                revoked: false,
                manifestHex: 'BB',
            };
            const b = {
                masterKey,
                seq: 7,
                observedAt: new Date('2026-01-01T00:00:00.000Z'),
                signingKey: 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb',
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            };

            for (const [firstFlush, secondFlush] of [
                [a, b],
                [b, a],
            ] as const) {
                await validators.insertValidatorIdentities(h.db, [{ masterKey, firstSeen: b.observedAt }]);
                await manifests.appendManifests(h.db, [firstFlush]);
                const result = await manifests.appendManifests(h.db, [secondFlush]);

                // B wins either way: replacing A when it is the later flush, surviving A when it is the earlier.
                const bIsSecond = secondFlush === b;
                expect(result.accepted).toEqual(bIsSecond ? [b] : []);
                expect(result.conflicted).toEqual(bIsSecond ? [] : [a]);

                const rows = await h.db.select().from(manifest);
                expect(rows).toHaveLength(1);
                expect(firstRow(rows).signingKey).toBe(b.signingKey);
                expect(firstRow(rows).manifestHex).toBe('AA');

                // The boot snapshot that reseeds the signing-key cache carries B, so a restart agrees
                // with the live cache and never flips attribution back to A.
                const snapshot = await manifests.loadSigningKeyResolverSnapshot(h.db);
                expect(snapshot).toHaveLength(1);
                expect(firstRow(snapshot).signingKey).toBe(b.signingKey);
                expect(firstRow(snapshot).seq).toBe(7);

                // A's sighting always leaves as the conflict, whether A was displaced or arrived and lost.
                const events = await h.db.select().from(collectorEvent);
                expect(events).toHaveLength(1);
                expect(firstRow(events).reason).toBe('manifest_conflict');
                expect(firstRow(events).observedAt).toEqual(a.observedAt);

                await truncateAll(h.db);
            }
        });

        it('appendManifests records a conflict when a canonically earlier verified blob displaces a same-evidence persisted one', async () => {
            // Two signature-verified manifests for one (master, seq) that agree on signing key, domain,
            // and revocation but carry different manifest blobs: blob-only validator equivocation. 'AA'
            // sorts canonically ahead of 'BB', so the earlier blob replaces the persisted one. The
            // displaced verified sighting must still leave as a conflict, never silently erased.
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-01-02T00:00:00.000Z');
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
            await manifests.appendManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: t1, signingKey: earlierSigningKey, domain: 'example.com', revoked: false, manifestHex: 'BB' },
            ]);
            const result = await manifests.appendManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: t2, signingKey: earlierSigningKey, domain: 'example.com', revoked: false, manifestHex: 'AA' },
            ]);

            expect(result.accepted.map((row) => row.manifestHex)).toEqual(['AA']);
            expect(result.conflicted).toHaveLength(0);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).manifestHex).toBe('AA');
            expect(firstRow(rows).observedAt).toEqual(t2);
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('manifest_conflict');
            expect(firstRow(events).observedAt).toEqual(t1);
        });

        it('appendManifests conflicts a losing verified blob and issues no tuple update for the kept winner', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-01-02T00:00:00.000Z');
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
            await manifests.appendManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: t1, signingKey: earlierSigningKey, domain: 'example.com', revoked: false, manifestHex: 'AA' },
            ]);
            const before = await manifestRowVersion(h.db);

            // 'BB' loses to the persisted 'AA', so the persisted row stays and no update is written.
            const result = await manifests.appendManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: t2, signingKey: earlierSigningKey, domain: 'example.com', revoked: false, manifestHex: 'BB' },
            ]);

            expect(result.accepted).toHaveLength(0);
            expect(result.conflicted.map((row) => row.manifestHex)).toEqual(['BB']);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).manifestHex).toBe('AA');
            expect(firstRow(rows).observedAt).toEqual(t1);
            // The losing input's sighting still surfaces as a conflict.
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('manifest_conflict');
            expect(firstRow(events).observedAt).toEqual(t2);
            // No tuple update for the losing conflict: the row's system version is unchanged.
            expect(await manifestRowVersion(h.db)).toBe(before);
        });

        it('appendManifests accepts an exact replay without rewriting the persisted row', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
            const row = {
                masterKey: 'V1',
                seq: 1,
                observedAt: t1,
                signingKey: 'SK',
                domain: 'example.com',
                revoked: false,
                manifestHex: 'AA',
            };
            await manifests.appendManifests(h.db, [row]);
            const before = await manifestRowVersion(h.db);

            const result = await manifests.appendManifests(h.db, [{ ...row }]);

            // Replay is accepted for classification but writes nothing: identical evidence and observedAt.
            expect(result.accepted).toHaveLength(1);
            expect(result.conflicted).toHaveLength(0);
            expect(await manifestRowVersion(h.db)).toBe(before);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('appendNodeGeo stores one row per placement change and dedupes on (node, changed_at)', async () => {
            await nodes.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: new Date() }]);
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-02-01T00:00:00.000Z');
            await nodes.appendNodeGeo(h.db, [
                {
                    nodePublicKey: 'N1',
                    changedAt: t1,
                    ip: '1.1.1.1',
                    lat: 1,
                    lon: 2,
                    country: 'US',
                    countryCode: 'US',
                    region: 'Oregon',
                    regionCode: 'OR',
                },
            ]);
            await nodes.appendNodeGeo(h.db, [{ nodePublicKey: 'N1', changedAt: t1, ip: '1.1.1.1', lat: 1, lon: 2 }]); // dup changed_at
            await nodes.appendNodeGeo(h.db, [
                { nodePublicKey: 'N1', changedAt: t2, ip: '2.2.2.2', lat: 9, lon: 9, country: 'DE' },
            ]);
            const rows = await h.db.select().from(nodeGeo).orderBy(nodeGeo.changedAt);
            expect(rows).toHaveLength(2);
            const [first, second] = rows;
            if (first === undefined || second === undefined) {
                throw new Error('expected two node_geo rows');
            }
            expect(first.regionCode).toBe('OR');
            expect(second.country).toBe('DE');
        });
    });

    describe('nodes', () => {
        const nodeKey = 'N1' as never;
        const t = (s: string): Date => new Date(`2026-03-01T00:00:${s}.000Z`);

        function obs(over: Partial<Parameters<typeof nodes.recordNodeObservations>[1][number]> = {}) {
            return {
                publicKey: nodeKey,
                observedAt: t('01'),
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

        // One current coverage row per node, so the whole table is the current state.
        async function currentCoverage() {
            return h.db.select().from(nodeCoverage);
        }

        async function pruneEvents() {
            return h.db.select().from(nodePruneEvent).orderBy(nodePruneEvent.observedAt);
        }

        it('appendNodeVersions stores one row per change and is idempotent per changed_at', async () => {
            await nodes.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: new Date() }]);
            await nodes.appendNodeVersions(h.db, [{ nodePublicKey: 'N1', changedAt: t('00'), version: '2.0.0' }]);
            await nodes.appendNodeVersions(h.db, [{ nodePublicKey: 'N1', changedAt: t('02'), version: '2.1.0' }]);
            // Same PK, different version: first write must win.
            await nodes.appendNodeVersions(h.db, [{ nodePublicKey: 'N1', changedAt: t('02'), version: '9.9.9' }]);
            const rows = await h.db.select().from(nodeVersion).orderBy(nodeVersion.changedAt);
            expect(rows.map((r) => r.version)).toEqual(['2.0.0', '2.1.0']);
        });

        it('appendNodeStates stores one row per change and is idempotent per changed_at', async () => {
            await nodes.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: new Date() }]);
            await nodes.appendNodeStates(h.db, [{ nodePublicKey: 'N1', changedAt: t('00'), serverState: 'full' }]);
            await nodes.appendNodeStates(h.db, [{ nodePublicKey: 'N1', changedAt: t('02'), serverState: 'syncing' }]);
            await nodes.appendNodeStates(h.db, [{ nodePublicKey: 'N1', changedAt: t('02'), serverState: 'proposing' }]);
            const rows = await h.db.select().from(nodeState).orderBy(nodeState.changedAt);
            expect(rows.map((r) => r.serverState)).toEqual(['full', 'syncing']);
        });

        it('recordNodeObservations appends node changelogs only when persisted values change', async () => {
            await nodes.recordNodeObservations(h.db, [obs()]);
            await nodes.recordNodeObservations(h.db, [
                obs({ observedAt: t('02'), newestLedger: 240, ledgerCount: 141 }),
            ]);
            await nodes.recordNodeObservations(h.db, [
                obs({
                    observedAt: t('03'),
                    version: '2.1.0',
                    serverState: 'syncing',
                    newestLedger: 260,
                    ledgerCount: 161,
                }),
            ]);

            expect(
                (await h.db.select().from(nodeVersion).orderBy(nodeVersion.changedAt)).map((r) => r.version),
            ).toEqual(['2.0.0', '2.1.0']);
            expect(
                (await h.db.select().from(nodeState).orderBy(nodeState.changedAt)).map((r) => r.serverState),
            ).toEqual(['full', 'syncing']);
            const coverageRows = await h.db.select().from(nodeCoverage);
            expect(coverageRows).toHaveLength(1);
            expect(firstRow(coverageRows)).toMatchObject({ newestLedger: 260, ledgerCount: 161 });
        });

        it('recordNodeObservations rolls back the changelog rows when the coverage write fails', async () => {
            // 1e19 overflows a Postgres bigint (max ~9.22e18), so the final coverage insert raises
            // numeric_value_out_of_range (22003) after the node identity + version + state changelog
            // rows were already staged in the same transaction. All of it must roll back together.
            await expectRejectsWithCode(nodes.recordNodeObservations(h.db, [obs({ ledgerCount: 1e19 })]), '22003');

            expect(await h.db.select().from(node)).toHaveLength(0);
            expect(await h.db.select().from(nodeVersion)).toHaveLength(0);
            expect(await h.db.select().from(nodeState)).toHaveLength(0);
            expect(await h.db.select().from(nodeCoverage)).toHaveLength(0);
        });

        // Version provenance: a listing carries the lister's possibly-stale cache of a peer, so it
        // must never overwrite a directly observed version. These cases exercise the write rule in
        // changedNodeVersionRows (DOCS 5.1, 6.5). `listed` mirrors a real listed-only peer: no state.
        function listed(over: Partial<Parameters<typeof nodes.recordNodeObservations>[1][number]> = {}) {
            return obs({ direct: false, serverState: null, ...over });
        }

        async function versionRows() {
            return (await h.db.select().from(nodeVersion).orderBy(nodeVersion.changedAt)).map((r) => ({
                version: r.version,
                direct: r.direct,
            }));
        }

        it('recordNodeObservations does not let a stale listing downgrade a directly observed version', async () => {
            await nodes.recordNodeObservations(h.db, [obs({ version: '2.0.0' })]);
            await nodes.recordNodeObservations(h.db, [listed({ observedAt: t('02'), version: '1.9.0' })]);

            // The direct 2.0.0 stands; the second-hand 1.9.0 writes no downgrade row.
            expect(await versionRows()).toEqual([{ version: '2.0.0', direct: true }]);
        });

        it('recordNodeObservations lets a direct observation correct a listed value', async () => {
            await nodes.recordNodeObservations(h.db, [listed({ version: '1.9.0' })]);
            await nodes.recordNodeObservations(h.db, [obs({ observedAt: t('02'), version: '2.0.0' })]);

            expect(await versionRows()).toEqual([
                { version: '1.9.0', direct: false },
                { version: '2.0.0', direct: true },
            ]);
        });

        it('recordNodeObservations updates a listed value from another listing (both second-hand)', async () => {
            await nodes.recordNodeObservations(h.db, [listed({ version: '1.9.0' })]);
            await nodes.recordNodeObservations(h.db, [listed({ observedAt: t('02'), version: '1.9.1' })]);

            expect(await versionRows()).toEqual([
                { version: '1.9.0', direct: false },
                { version: '1.9.1', direct: false },
            ]);
        });

        it('recordNodeObservations updates a direct value from another direct observation', async () => {
            await nodes.recordNodeObservations(h.db, [obs({ version: '2.0.0' })]);
            await nodes.recordNodeObservations(h.db, [obs({ observedAt: t('02'), version: '2.1.0' })]);

            expect(await versionRows()).toEqual([
                { version: '2.0.0', direct: true },
                { version: '2.1.0', direct: true },
            ]);
        });

        it('recordNodeObservations records a first-sighting listing and lets a later direct correct it', async () => {
            // First sighting is a listing -> stored as direct = false, correctable later.
            await nodes.recordNodeObservations(h.db, [listed({ version: '3.0.0-rc1' })]);
            await nodes.recordNodeObservations(h.db, [obs({ observedAt: t('02'), version: '3.0.0' })]);

            expect(await versionRows()).toEqual([
                { version: '3.0.0-rc1', direct: false },
                { version: '3.0.0', direct: true },
            ]);
            // node_state is untouched by the listed-only sighting (listers carry version, not state).
            expect(
                (await h.db.select().from(nodeState).orderBy(nodeState.changedAt)).map((r) => r.serverState),
            ).toEqual(['full']);
        });

        it('recordNodeObservations inserts the first current coverage row and creates the node anchor', async () => {
            await nodes.recordNodeObservations(h.db, [obs()]);
            expect(await h.db.select().from(node)).toHaveLength(1);
            const rows = await currentCoverage();
            expect(rows).toHaveLength(1);
            expect(firstRow(rows)).toMatchObject({
                oldestLedger: 100,
                newestLedger: 200,
                ledgerRanges: 1,
                ledgerCount: 101,
            });
            expect(await pruneEvents()).toHaveLength(0);
        });

        it('recordNodeObservations updates the single current row in place across direct crawls', async () => {
            await nodes.recordNodeObservations(h.db, [obs()]);
            await nodes.recordNodeObservations(h.db, [
                obs({ observedAt: t('02'), newestLedger: 240, ledgerCount: 141 }),
            ]);
            const all = await currentCoverage();
            expect(all).toHaveLength(1); // one current row per node, updated in place
            expect(firstRow(all)).toMatchObject({ newestLedger: 240, ledgerCount: 141, oldestLedger: 100 });
            expect(firstRow(all).lastObservedAt.toISOString()).toBe(t('02').toISOString());
            expect(await pruneEvents()).toHaveLength(0);
        });

        it('recordNodeObservations appends one prune event with exact previous and new counts on a decrease', async () => {
            await nodes.recordNodeObservations(h.db, [obs({ ledgerCount: 100 })]);
            await nodes.recordNodeObservations(h.db, [
                obs({ observedAt: t('02'), oldestLedger: 121, newestLedger: 240, ledgerCount: 80 }),
            ]);
            const all = await currentCoverage();
            expect(all).toHaveLength(1); // still one current row, updated in place
            expect(firstRow(all)).toMatchObject({ oldestLedger: 121, newestLedger: 240, ledgerCount: 80 });

            const events = await pruneEvents();
            expect(events).toHaveLength(1);
            expect(firstRow(events)).toMatchObject({
                nodePublicKey: 'N1',
                previousLedgerCount: 100,
                newLedgerCount: 80,
                oldestLedger: 121,
            });
            expect(firstRow(events).observedAt.toISOString()).toBe(t('02').toISOString());
        });

        it('recordNodeObservations replays a prune idempotently on (node, observed_at)', async () => {
            await nodes.recordNodeObservations(h.db, [obs({ ledgerCount: 100 })]);
            const decrease = obs({ observedAt: t('02'), oldestLedger: 121, newestLedger: 240, ledgerCount: 80 });
            await nodes.recordNodeObservations(h.db, [decrease]);
            // Replaying the same crawl must not append a second prune event or a second current row.
            await nodes.recordNodeObservations(h.db, [decrease]);
            expect(await currentCoverage()).toHaveLength(1);
            expect(await pruneEvents()).toHaveLength(1);
        });

        it('recordNodeObservations records exactly the two decreases in a 100 -> 80 -> 90 -> 70 batch', async () => {
            await nodes.recordNodeObservations(h.db, [obs({ ledgerCount: 100 })]);
            await nodes.recordNodeObservations(h.db, [
                obs({ observedAt: t('02'), oldestLedger: 121, ledgerCount: 80 }),
                obs({ observedAt: t('03'), oldestLedger: 111, ledgerCount: 90 }),
                obs({ observedAt: t('04'), oldestLedger: 131, ledgerCount: 70 }),
            ]);
            const current = await currentCoverage();
            expect(current).toHaveLength(1);
            expect(firstRow(current).ledgerCount).toBe(70); // final state
            // Only the two decreases against the immediately preceding current value are prune events:
            // 100 -> 80 and 90 -> 70. The 80 -> 90 increase is not.
            const events = await pruneEvents();
            expect(events.map((e) => ({ previous: e.previousLedgerCount, next: e.newLedgerCount }))).toEqual([
                { previous: 100, next: 80 },
                { previous: 90, next: 70 },
            ]);
        });

        it('recordNodeObservations leaves current coverage untouched for a second-hand observation', async () => {
            await nodes.recordNodeObservations(h.db, [obs()]);
            await nodes.recordNodeObservations(h.db, [
                obs({ observedAt: t('02'), direct: false, oldestLedger: 150, newestLedger: 240, ledgerCount: 91 }),
            ]);
            const all = await currentCoverage();
            expect(all).toHaveLength(1);
            // The whole row (including last_observed_at) is untouched: a listing never updates coverage.
            expect(firstRow(all)).toMatchObject({ oldestLedger: 100, newestLedger: 200, ledgerCount: 101 });
            expect(firstRow(all).lastObservedAt.toISOString()).toBe(t('01').toISOString());
            expect(await pruneEvents()).toHaveLength(0);
        });

        it('recordNodeObservations does not create a coverage row from a second-hand-only sighting', async () => {
            await nodes.recordNodeObservations(h.db, [obs({ direct: false, serverState: null })]);
            expect(await currentCoverage()).toHaveLength(0);
            // A later direct reading with parsed coverage creates the first current row.
            await nodes.recordNodeObservations(h.db, [obs({ observedAt: t('02'), oldestLedger: 150 })]);
            const all = await currentCoverage();
            expect(all).toHaveLength(1);
            expect(firstRow(all)).toMatchObject({ oldestLedger: 150, newestLedger: 200, ledgerCount: 101 });
            expect(await pruneEvents()).toHaveLength(0);
        });

        it('recordNodeObservations leaves current coverage untouched for a direct reading without parsed coverage', async () => {
            await nodes.recordNodeObservations(h.db, [obs()]);
            await nodes.recordNodeObservations(h.db, [
                obs({
                    observedAt: t('02'),
                    oldestLedger: null,
                    newestLedger: null,
                    ledgerRanges: null,
                    ledgerCount: null,
                }),
            ]);
            const all = await currentCoverage();
            expect(all).toHaveLength(1);
            expect(firstRow(all).lastObservedAt.toISOString()).toBe(t('01').toISOString());
        });

        it('recordNodeObservations folds duplicate in-place updates for one node in one batch', async () => {
            await nodes.recordNodeObservations(h.db, [obs()]);
            await nodes.recordNodeObservations(h.db, [
                obs({ observedAt: t('02'), newestLedger: 240, ledgerCount: 141 }),
                obs({ observedAt: t('03'), newestLedger: 260, ledgerCount: 161 }),
            ]);
            const all = await currentCoverage();
            expect(all).toHaveLength(1); // both folded into the same current row
            expect(firstRow(all)).toMatchObject({ oldestLedger: 100, newestLedger: 260, ledgerCount: 161 });
            expect(firstRow(all).lastObservedAt.toISOString()).toBe(t('03').toISOString());
        });

        it('recordNodeObservations folds duplicate first sightings of a brand-new node into one current row', async () => {
            await nodes.recordNodeObservations(h.db, [
                obs(),
                obs({ observedAt: t('02'), newestLedger: 240, ledgerCount: 141 }),
            ]);
            const all = await currentCoverage();
            expect(all).toHaveLength(1); // the second sighting updates the row created by the first
            expect(firstRow(all)).toMatchObject({ oldestLedger: 100, newestLedger: 240, ledgerCount: 141 });
            expect(firstRow(all).lastObservedAt.toISOString()).toBe(t('02').toISOString());
        });

        it('insertNodeProbe stores one row per probe', async () => {
            await nodes.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: new Date() }]);
            // node_probe is range partitioned by observed_at; the raw insert primitive assumes its
            // covering partition already exists (recordNodeProbes creates it, this direct test must not).
            await ensureProbePartition(h.db, t('01'));
            await nodes.insertNodeProbe(h.db, [
                { nodePublicKey: 'N1', observedAt: t('01'), rttMs: 12, result: 'success' },
                { nodePublicKey: 'N1', observedAt: t('02'), rttMs: 15, result: 'success' },
            ]);
            const rows = await h.db.select().from(nodeProbe);
            expect(rows).toHaveLength(2);
        });

        it('toNodeAnchors keeps the earliest observed_at per node key', () => {
            const anchors = nodes.toNodeAnchors([
                { nodePublicKey: 'N1' as never, observedAt: t('03') },
                { nodePublicKey: 'N1' as never, observedAt: t('01') },
                { nodePublicKey: 'N2' as never, observedAt: t('02') },
            ]);
            const byKey = Object.fromEntries(anchors.map((a) => [a.publicKey, a.firstSeen.toISOString()]));
            expect(byKey['N1']).toBe(t('01').toISOString());
            expect(byKey['N2']).toBe(t('02').toISOString());
        });
    });

    describe('node connection sessions', () => {
        const sessionNodeKey = 'NS1' as never;
        const t = (s: string): Date => new Date(`2026-05-01T00:00:${s}.000Z`);

        function start(over: Partial<Parameters<typeof nodes.openNodeConnectionSession>[1]> = {}) {
            return {
                nodePublicKey: sessionNodeKey,
                endpointUrl: 'wss://198.51.100.7:51233',
                openedAt: t('01'),
                ...over,
            };
        }

        it('openNodeConnectionSession inserts the node anchor and one open session', async () => {
            const opened = await nodes.openNodeConnectionSession(h.db, start());

            expect(opened.supersededSessionId).toBeNull();
            expect(await h.db.select().from(node)).toHaveLength(1);
            const rows = await h.db.select().from(nodeConnectionSession);
            expect(rows).toHaveLength(1);
            const row = firstRow(rows);
            expect(row.sessionId).toBe(opened.sessionId);
            expect(row.endpointUrl).toBe('wss://198.51.100.7:51233');
            expect(row.closedAt).toBeNull();
            expect(row.closeReason).toBeNull();
            expect(row.closeCode).toBeNull();
        });

        it('a second open session for the same node violates the one-open partial unique index', async () => {
            await nodes.openNodeConnectionSession(h.db, start());
            await expectRejectsWithCode(
                nodes.insertNodeConnectionSession(h.db, {
                    nodePublicKey: 'NS1',
                    endpointUrl: 'wss://198.51.100.8:51233',
                    openedAt: t('02'),
                }),
                '23505',
            );
        });

        it('closeNodeConnectionSession sets closed_at, reason, and code, and a repeat close is a no-op', async () => {
            const opened = await nodes.openNodeConnectionSession(h.db, start());
            await nodes.closeNodeConnectionSession(h.db, {
                sessionId: opened.sessionId,
                closedAt: t('05'),
                reason: 'close',
                closeCode: 1006,
            });
            await nodes.closeNodeConnectionSession(h.db, {
                sessionId: opened.sessionId,
                closedAt: t('09'),
                reason: 'error',
                closeCode: null,
            });

            const row = firstRow(await h.db.select().from(nodeConnectionSession));
            expect(row.closedAt?.toISOString()).toBe('2026-05-01T00:00:05.000Z');
            expect(row.closeReason).toBe('close');
            expect(row.closeCode).toBe(1006);
        });

        it('closeOpenNodeConnectionSessions closes every open session and returns the count', async () => {
            await nodes.openNodeConnectionSession(h.db, start());
            await nodes.openNodeConnectionSession(h.db, start({ nodePublicKey: 'NS2' as never }));

            const closed = await nodes.closeOpenNodeConnectionSessions(h.db, {
                closedAt: t('30'),
                reason: 'observer_restart',
            });

            expect(closed).toBe(2);
            const rows = await h.db.select().from(nodeConnectionSession);
            expect(rows.every((r) => r.closeReason === 'observer_restart')).toBe(true);
            expect(
                await nodes.closeOpenNodeConnectionSessions(h.db, { closedAt: t('31'), reason: 'observer_restart' }),
            ).toBe(0);
        });

        it('the interval-order check rejects closed_at before opened_at', async () => {
            const opened = await nodes.openNodeConnectionSession(h.db, start({ openedAt: t('10') }));
            await expectRejectsWithCode(
                nodes.closeNodeConnectionSession(h.db, {
                    sessionId: opened.sessionId,
                    closedAt: t('05'),
                    reason: 'close',
                    closeCode: null,
                }),
                '23514',
            );
        });

        it('the close-lifecycle check rejects half-closed and half-open rows', async () => {
            await nodes.insertNodeIdentities(h.db, [{ publicKey: 'NS1', firstSeen: t('00') }]);
            const base = { nodePublicKey: 'NS1', endpointUrl: 'wss://198.51.100.7:51233', openedAt: t('01') };

            // Closed without a reason.
            await expectRejectsWithCode(
                h.db.insert(nodeConnectionSession).values({ ...base, closedAt: t('02') }),
                '23514',
            );
            // Open with a reason.
            await expectRejectsWithCode(
                h.db.insert(nodeConnectionSession).values({ ...base, closeReason: 'close' }),
                '23514',
            );
            // Open with a close code.
            await expectRejectsWithCode(
                h.db.insert(nodeConnectionSession).values({ ...base, closeCode: 1000 }),
                '23514',
            );
        });

        it('openNodeConnectionSession supersedes a stale open row and returns its id', async () => {
            const stale = await nodes.openNodeConnectionSession(h.db, start({ openedAt: t('01') }));
            const reopened = await nodes.openNodeConnectionSession(
                h.db,
                start({ openedAt: t('20'), endpointUrl: 'wss://198.51.100.9:443' }),
            );

            expect(reopened.supersededSessionId).toBe(stale.sessionId);
            const rows = await h.db.select().from(nodeConnectionSession).orderBy(nodeConnectionSession.openedAt);
            expect(rows).toHaveLength(2);
            expect(rows[0]?.closeReason).toBe('superseded');
            expect(rows[0]?.closedAt?.toISOString()).toBe('2026-05-01T00:00:20.000Z');
            expect(rows[1]?.closedAt).toBeNull();
            expect(rows[1]?.endpointUrl).toBe('wss://198.51.100.9:443');
        });
    });

    describe('unl', () => {
        it('appendPublisherManifests is idempotent on identical same-seq evidence', async () => {
            await unl.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'u', name: 'n' }]);
            const row = publisherManifestRow(1);
            await unl.appendPublisherManifests(h.db, [row, { ...row }]);
            // A replay of the exact same evidence for the same (publisher_id, seq) is a no-op.
            await unl.appendPublisherManifests(h.db, [publisherManifestRow(1)]);
            expect(await h.db.select().from(publisherManifest)).toHaveLength(1);
        });

        it('appendPublisherManifests replays an exact row when revoked uses its database default', async () => {
            await unl.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'u', name: 'n' }]);
            const fixture = publisherManifestRow(1);
            const row = {
                publisherId: fixture.publisherId,
                seq: fixture.seq,
                observedAt: fixture.observedAt,
                signingKey: fixture.signingKey,
                domain: fixture.domain,
                manifestHex: fixture.manifestHex,
            };

            await unl.appendPublisherManifests(h.db, [row]);
            await expect(unl.appendPublisherManifests(h.db, [row])).resolves.toBeUndefined();

            const rows = await h.db.select().from(publisherManifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).revoked).toBe(false);
        });

        it('appendPublisherManifests rejects divergent same-key evidence in both input orders', async () => {
            await unl.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'u', name: 'n' }]);
            const exact = publisherManifestRow(1);
            const divergent = { ...exact, manifestHex: 'forked' };

            await expect(unl.appendPublisherManifests(h.db, [divergent, exact])).rejects.toThrow(
                PublisherManifestConflictError,
            );
            await expect(unl.appendPublisherManifests(h.db, [exact, divergent])).rejects.toThrow(
                PublisherManifestConflictError,
            );
            expect(await h.db.select().from(publisherManifest)).toHaveLength(0);
        });

        it('appendPublisherManifests lets a surrounding transaction roll back before dependent writes', async () => {
            const exact = publisherManifestRow(1);
            const divergent = { ...exact, manifestHex: 'forked' };

            await expect(
                h.db.transaction(async (tx) => {
                    await unl.upsertPublishers(tx, [{ publisherId: publisherIdA, uri: 'u', name: 'n' }]);
                    await unl.appendPublisherManifests(tx, [exact, divergent]);
                }),
            ).rejects.toThrow(PublisherManifestConflictError);

            expect(await h.db.select().from(publisher)).toHaveLength(0);
            expect(await h.db.select().from(publisherManifest)).toHaveLength(0);
        });

        it('appendPublisherManifests classifies a concurrently committed winner', async () => {
            await unl.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'u', name: 'n' }]);
            const winner = publisherManifestRow(1);
            const winnerWritten = deferred();
            const releaseWinner = deferred();
            const winnerTransaction = h.db.transaction(async (tx) => {
                await unl.appendPublisherManifests(tx, [winner]);
                winnerWritten.resolve();
                await releaseWinner.promise;
            });
            await winnerWritten.promise;

            const conflictingWrite = unl.appendPublisherManifests(h.db, [{ ...winner, manifestHex: 'forked' }]);
            await waitForConcurrentLockWait(h.db);
            releaseWinner.resolve();

            await winnerTransaction;
            await expect(conflictingWrite).rejects.toThrow(PublisherManifestConflictError);
            expect(await h.db.select().from(publisherManifest)).toEqual([
                expect.objectContaining({ manifestHex: winner.manifestHex }),
            ]);
        });

        it('appendPublisherManifests raises the tagged conflict when same-seq evidence diverges', async () => {
            await unl.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'u', name: 'n' }]);
            await unl.appendPublisherManifests(h.db, [publisherManifestRow(1)]);
            await expect(
                unl.appendPublisherManifests(h.db, [{ ...publisherManifestRow(1), manifestHex: 'forked' }]),
            ).rejects.toThrow(PublisherManifestConflictError);
        });

        it('recordPublisherUnlSnapshot treats the same list from a different source URI as replay', async () => {
            await unl.recordPublisherUnlSnapshot(h.db, unlSnapshot('https://example.test/unl'));
            await unl.recordPublisherUnlSnapshot(h.db, unlSnapshot('https://mirror.example.test/unl'));

            const rows = await h.db.select().from(unlList);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).sourceUri).toBe('https://example.test/unl');
        });

        it('recordPublisherUnlSnapshot throws the tagged conflict when publisher manifest evidence diverges', async () => {
            await unl.recordPublisherUnlSnapshot(h.db, unlSnapshot('https://example.test/unl'));

            const diverged = unlSnapshot('https://example.test/unl');
            await expect(
                unl.recordPublisherUnlSnapshot(h.db, {
                    ...diverged,
                    listSequence: unlListSeq(2),
                    publisherManifest: { ...diverged.publisherManifest, manifestHex: 'publisher-manifest-1-forked' },
                }),
            ).rejects.toThrow(PublisherManifestConflictError);
        });

        it('recordPublisherUnlSnapshot raises the tagged UNL sequence conflict when list evidence diverges', async () => {
            await unl.recordPublisherUnlSnapshot(h.db, unlSnapshot('https://example.test/unl'));

            // Same publisher and list sequence, identical manifest evidence (so the manifest replay
            // check passes), but a different signed blob: the list-row replay check must reject it as a
            // sequence conflict rather than swallowing the divergence via onConflictDoNothing. The
            // diverging snapshot also carries a new validator entry to prove the whole tx rolls back.
            const newValidator = validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf');
            const diverged = unlSnapshot('https://example.test/unl');
            await expect(
                unl.recordPublisherUnlSnapshot(h.db, {
                    ...diverged,
                    blobSha256: 'B'.repeat(64),
                    signature: 'DIVERGENT-SIGNATURE',
                    entries: [{ validatorMasterKey: newValidator, manifest: null }],
                }),
            ).rejects.toThrow(UnlSequenceConflictError);

            // The transaction rolled back: no second list row lands, the first snapshot's signature is
            // untouched, and the diverging snapshot's validator anchor never persisted.
            const lists = await h.db.select().from(unlList);
            expect(lists).toHaveLength(1);
            expect(firstRow(lists).signature).toBe('ABCD');
            expect(
                await h.db
                    .select()
                    .from(validator)
                    .where(eq(validator.masterKey, 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf')),
            ).toHaveLength(0);
        });

        it('recordPublisherUnlSnapshot classifies blob reuse under another sequence in both orders', async () => {
            const newValidatorValue = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
            const newValidator = validatorKey(newValidatorValue);

            for (const [firstSequence, conflictingSequence] of [
                [1, 2],
                [2, 1],
            ] as const) {
                const first = unlSnapshot('https://example.test/unl');
                await unl.recordPublisherUnlSnapshot(h.db, {
                    ...first,
                    listSequence: unlListSeq(firstSequence),
                });

                const conflicting = unlSnapshot('https://example.test/unl');
                await expect(
                    unl.recordPublisherUnlSnapshot(h.db, {
                        ...conflicting,
                        listSequence: unlListSeq(conflictingSequence),
                        entries: [{ validatorMasterKey: newValidator, manifest: null }],
                    }),
                ).rejects.toThrow(UnlSequenceConflictError);

                const lists = await h.db.select().from(unlList);
                expect(lists).toHaveLength(1);
                expect(firstRow(lists).listSequence).toBe(firstSequence);
                expect(await h.db.select().from(unlListEntry)).toHaveLength(0);
                expect(
                    await h.db.select().from(validator).where(eq(validator.masterKey, newValidatorValue)),
                ).toHaveLength(0);
                await truncateAll(h.db);
            }
        });

        it('recordPublisherUnlSnapshot classifies a concurrent primary-key winner', async () => {
            const snapshot = unlSnapshot('https://example.test/unl');
            await unl.recordPublisherUnlSnapshot(h.db, snapshot);
            const winner = firstRow(await h.db.select().from(unlList));
            await h.db.delete(unlList);
            const winnerWritten = deferred();
            const releaseWinner = deferred();
            const winnerTransaction = h.db.transaction(async (tx) => {
                await tx.insert(unlList).values(winner);
                winnerWritten.resolve();
                await releaseWinner.promise;
            });
            await winnerWritten.promise;

            const conflictingWrite = unl.recordPublisherUnlSnapshot(h.db, {
                ...snapshot,
                blobSha256: 'B'.repeat(64),
                signature: 'DIVERGENT-SIGNATURE',
            });
            await waitForConcurrentLockWait(h.db);
            releaseWinner.resolve();

            await winnerTransaction;
            await expect(conflictingWrite).rejects.toThrow(UnlSequenceConflictError);
            expect(await h.db.select().from(unlList)).toEqual([winner]);
        });

        it('recordPublisherUnlSnapshot classifies a concurrent secondary-key winner', async () => {
            const snapshot = unlSnapshot('https://example.test/unl');
            await unl.recordPublisherUnlSnapshot(h.db, snapshot);
            const winner = firstRow(await h.db.select().from(unlList));
            await h.db.delete(unlList);
            const winnerWritten = deferred();
            const releaseWinner = deferred();
            const winnerTransaction = h.db.transaction(async (tx) => {
                await tx.insert(unlList).values(winner);
                winnerWritten.resolve();
                await releaseWinner.promise;
            });
            await winnerWritten.promise;

            const conflictingWrite = unl.recordPublisherUnlSnapshot(h.db, {
                ...snapshot,
                listSequence: unlListSeq(2),
            });
            await waitForConcurrentLockWait(h.db);
            releaseWinner.resolve();

            await winnerTransaction;
            await expect(conflictingWrite).rejects.toThrow(UnlSequenceConflictError);
            expect(await h.db.select().from(unlList)).toEqual([winner]);
        });

        it('recordPublisherUnlSnapshot persists membership without an embedded manifest', async () => {
            const masterValue = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
            const masterKey = validatorKey(masterValue);

            const accepted = await unl.recordPublisherUnlSnapshot(h.db, {
                ...unlSnapshot('https://example.test/unl'),
                entries: [{ validatorMasterKey: masterKey, manifest: null }],
            });

            expect(accepted).toEqual([]);
            expect(await h.db.select().from(unlList)).toHaveLength(1);
            const entries = await h.db.select().from(unlListEntry);
            expect(entries).toHaveLength(1);
            expect(firstRow(entries)).toMatchObject({
                validatorMasterKey: masterValue,
                validatorManifestSeq: null,
            });
        });

        it('recordPublisherUnlSnapshot links accepted and replayed embedded validator manifests', async () => {
            const acceptedMasterValue = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
            const replayMasterValue = 'nHBWa56Vr7csoFcCnEPzCCKVvnDQw3L28mATgHYQMGtbEfUjuYyB';
            const acceptedMaster = validatorKey(acceptedMasterValue);
            const replayMaster = validatorKey(replayMasterValue);
            const acceptedSeq = activeManifestSeq(3);
            const replaySeq = activeManifestSeq(4);
            const signingKeyValue = signingKey('n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc');
            const replayManifest = {
                evidence: 'verified' as const,
                masterKey: replayMaster,
                seq: replaySeq,
                signingKey: signingKeyValue,
                domain: 'replay.example',
                revoked: false as const,
                manifestHex: 'REPLAY',
            };
            await manifests.recordManifestObservations(h.db, [
                { ...replayManifest, observedAt: new Date('2026-01-01T00:00:00.000Z') },
            ]);

            const accepted = await unl.recordPublisherUnlSnapshot(h.db, {
                ...unlSnapshot('https://example.test/unl'),
                entries: [
                    {
                        validatorMasterKey: acceptedMaster,
                        manifest: {
                            evidence: 'verified',
                            masterKey: acceptedMaster,
                            seq: acceptedSeq,
                            signingKey: signingKeyValue,
                            domain: 'accepted.example',
                            revoked: false,
                            manifestHex: 'ACCEPTED',
                        },
                    },
                    {
                        validatorMasterKey: replayMaster,
                        manifest: replayManifest,
                    },
                ],
            });

            const entries = await h.db.select().from(unlListEntry).orderBy(unlListEntry.validatorMasterKey);
            expect(entries).toHaveLength(2);
            expect(
                Object.fromEntries(entries.map((entry) => [entry.validatorMasterKey, entry.validatorManifestSeq])),
            ).toEqual({
                [acceptedMasterValue]: 3,
                [replayMasterValue]: 4,
            });
            expect(accepted.map((manifest) => [manifest.masterKey, manifest.seq])).toEqual([
                [acceptedMaster, acceptedSeq],
                [replayMaster, replaySeq],
            ]);
            expect(await h.db.select().from(manifest)).toHaveLength(2);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('recordPublisherUnlSnapshot links the accepted replay in both same-key input orders', async () => {
            const masterValue = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
            const masterKey = validatorKey(masterValue);
            const seq = activeManifestSeq(7);
            // exact must sort canonically ahead of divergent so the replay stays the accepted winner
            // across batches; 'n94Dw...' sorts before 'n9Jqf...'.
            const acceptedSigningKey = signingKey('n94DwExqkZmG313EigtAftFsLbQmEig4bTqmZo6A3j4PZorfLkBT');
            const conflictingSigningKey = signingKey('n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc');
            const exact = {
                evidence: 'verified' as const,
                masterKey,
                seq,
                signingKey: acceptedSigningKey,
                domain: 'example.com',
                revoked: false as const,
                manifestHex: 'EXACT',
            };
            const divergent = { ...exact, signingKey: conflictingSigningKey, manifestHex: 'DIVERGENT' };
            await manifests.recordManifestObservations(h.db, [
                { ...exact, observedAt: new Date('2026-01-01T00:00:00.000Z') },
            ]);

            for (const [index, entries] of [
                [1, [divergent, exact]],
                [2, [exact, divergent]],
            ] as const) {
                const snapshot = unlSnapshot('https://example.test/unl');
                const accepted = await unl.recordPublisherUnlSnapshot(h.db, {
                    ...snapshot,
                    listSequence: unlListSeq(index),
                    blobSha256: String(index).repeat(64),
                    signature: `SIGNATURE-${index}`,
                    entries: entries.map((entry) => ({ validatorMasterKey: masterKey, manifest: entry })),
                });

                expect(accepted).toEqual([{ ...exact, observedAt: snapshot.acceptedAt }]);
                const persistedEntries = await h.db
                    .select()
                    .from(unlListEntry)
                    .where(eq(unlListEntry.listSequence, index));
                expect(persistedEntries).toHaveLength(1);
                expect(firstRow(persistedEntries).validatorManifestSeq).toBe(7);
            }
        });

        it('recordPublisherUnlSnapshot nulls only the manifest link when embedded manifest evidence conflicts', async () => {
            const masterValue = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
            const masterKey = validatorKey(masterValue);
            const seq = activeManifestSeq(8);
            // The persisted evidence must sort canonically ahead of the embedded conflict so it stays
            // the winner and the embedded manifest is the rejected candidate whose link is nulled;
            // 'n94Dw...' sorts before 'n9Jqf...'.
            const existingSigningKey = signingKey('n94DwExqkZmG313EigtAftFsLbQmEig4bTqmZo6A3j4PZorfLkBT');
            const conflictingSigningKey = signingKey('n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc');
            await manifests.recordManifestObservations(h.db, [
                {
                    evidence: 'verified',
                    masterKey,
                    seq,
                    observedAt: new Date('2026-01-01T00:00:00.000Z'),
                    signingKey: existingSigningKey,
                    domain: 'example.com',
                    revoked: false,
                    manifestHex: 'EXISTING',
                },
            ]);

            const accepted = await unl.recordPublisherUnlSnapshot(h.db, {
                ...unlSnapshot('https://example.test/unl'),
                entries: [
                    {
                        validatorMasterKey: masterKey,
                        manifest: {
                            evidence: 'verified',
                            masterKey,
                            seq,
                            signingKey: conflictingSigningKey,
                            domain: 'example.com',
                            revoked: false,
                            manifestHex: 'CONFLICTING',
                        },
                    },
                ],
            });

            expect(await h.db.select().from(unlList)).toHaveLength(1);
            const entry = firstRow(await h.db.select().from(unlListEntry));
            expect(entry.validatorMasterKey).toBe(masterValue);
            expect(entry.validatorManifestSeq).toBeNull();
            expect(accepted).toEqual([]);
            const manifestRow = firstRow(await h.db.select().from(manifest));
            expect(manifestRow.signingKey).toBe('n94DwExqkZmG313EigtAftFsLbQmEig4bTqmZo6A3j4PZorfLkBT');
            expect(manifestRow.manifestHex).toBe('EXISTING');
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).kind).toBe('identity_ingestion_rejected');
            expect(firstRow(events).subject).toBe(`${masterValue}#8`);
            expect(firstRow(events).reason).toBe('manifest_conflict');
        });

        it('recordPublisherUnlSnapshot links a canonically earlier embedded manifest that replaces a persisted one', async () => {
            // The embedded manifest equivocates with a persisted one for the same (master, seq) but sorts
            // canonically ahead ('n94Dw...' < 'n9Jqf...'), so persistence accepts it, the displaced
            // persisted evidence leaves as a conflict, and the link attaches to the accepted winner,
            // never to rejected evidence.
            const masterValue = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
            const masterKey = validatorKey(masterValue);
            const seq = activeManifestSeq(8);
            const persistedSigningKey = signingKey('n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc');
            const winningSigningKey = signingKey('n94DwExqkZmG313EigtAftFsLbQmEig4bTqmZo6A3j4PZorfLkBT');
            await manifests.recordManifestObservations(h.db, [
                {
                    evidence: 'verified',
                    masterKey,
                    seq,
                    observedAt: new Date('2026-01-01T00:00:00.000Z'),
                    signingKey: persistedSigningKey,
                    domain: 'example.com',
                    revoked: false,
                    manifestHex: 'PERSISTED',
                },
            ]);

            const accepted = await unl.recordPublisherUnlSnapshot(h.db, {
                ...unlSnapshot('https://example.test/unl'),
                entries: [
                    {
                        validatorMasterKey: masterKey,
                        manifest: {
                            evidence: 'verified',
                            masterKey,
                            seq,
                            signingKey: winningSigningKey,
                            domain: 'example.com',
                            revoked: false,
                            manifestHex: 'WINNER',
                        },
                    },
                ],
            });

            // The embedded winner is accepted and returned for cache warming.
            expect(accepted.map((m) => [m.masterKey, m.seq])).toEqual([[masterKey, seq]]);
            // The link attaches to the accepted (winning) evidence, not the displaced persisted one.
            const entry = firstRow(await h.db.select().from(unlListEntry));
            expect(entry.validatorMasterKey).toBe(masterValue);
            expect(entry.validatorManifestSeq).toBe(8);
            // The manifest row is now the canonical winner.
            const manifestRow = firstRow(await h.db.select().from(manifest));
            expect(manifestRow.signingKey).toBe('n94DwExqkZmG313EigtAftFsLbQmEig4bTqmZo6A3j4PZorfLkBT');
            expect(manifestRow.manifestHex).toBe('WINNER');
            // The displaced persisted evidence leaves a conflict event carrying its own sighting.
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('manifest_conflict');
            expect(firstRow(events).subject).toBe(`${masterValue}#8`);
            expect(firstRow(events).observedAt).toEqual(new Date('2026-01-01T00:00:00.000Z'));
        });

        it('recordNegativeUnlSnapshot first sight opens intervals and anchors unseen validators', async () => {
            await unl.recordNegativeUnlSnapshot(
                h.db,
                negativeUnlSnapshot({
                    entries: [
                        { validatorMasterKey: validatorKey(validatorIdA), firstLedgerSequence: ledgerIndex(100) },
                        { validatorMasterKey: validatorKey(validatorIdB), firstLedgerSequence: ledgerIndex(120) },
                    ],
                }),
            );

            expect(await h.db.select().from(validator)).toHaveLength(2);
            const rows = await h.db.select().from(negativeUnl).orderBy(negativeUnl.disabledFromIndex);
            expect(rows).toHaveLength(2);
            expect(rows.map((row) => row.disabledFromIndex)).toEqual([100, 120]);
            expect(rows.every((row) => row.disabledToIndex === null)).toBe(true);
        });

        it('recordNegativeUnlSnapshot is idempotent on same-snapshot replay', async () => {
            const snapshot = negativeUnlSnapshot();

            await unl.recordNegativeUnlSnapshot(h.db, snapshot);
            await unl.recordNegativeUnlSnapshot(h.db, snapshot);

            const rows = await h.db.select().from(negativeUnl);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).disabledToIndex).toBeNull();
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('recordNegativeUnlSnapshot closes an absent validator at the polled ledger and chain close time', async () => {
            const closeTime = new Date('2026-01-01T00:02:00.000Z');
            await validators.insertValidatorIdentities(h.db, [{ masterKey: validatorIdA, firstSeen: new Date() }]);
            await unl.openNegativeUnl(h.db, [{ validatorMasterKey: validatorIdA, disabledFromIndex: 100 }]);

            await unl.recordNegativeUnlSnapshot(
                h.db,
                negativeUnlSnapshot({
                    ledgerIndex: ledgerIndex(200),
                    ledgerCloseTime: closeTime,
                    entries: [],
                }),
            );

            const row = firstRow(await h.db.select().from(negativeUnl));
            expect(row.disabledToIndex).toBe(200);
            expect(row.disabledToTime?.toISOString()).toBe(closeTime.toISOString());
        });

        it('recordNegativeUnlSnapshot closes every open interval when the NegativeUNL entry is missing', async () => {
            await validators.insertValidatorIdentities(h.db, [
                { masterKey: validatorIdA, firstSeen: new Date() },
                { masterKey: validatorIdB, firstSeen: new Date() },
            ]);
            await unl.openNegativeUnl(h.db, [
                { validatorMasterKey: validatorIdA, disabledFromIndex: 100 },
                { validatorMasterKey: validatorIdB, disabledFromIndex: 120 },
            ]);

            await unl.recordNegativeUnlSnapshot(
                h.db,
                negativeUnlSnapshot({
                    ledgerIndex: ledgerIndex(300),
                    ledgerCloseTime: new Date('2026-01-01T00:03:00.000Z'),
                    entries: [],
                }),
            );

            const rows = await h.db.select().from(negativeUnl).orderBy(negativeUnl.validatorMasterKey);
            expect(rows).toHaveLength(2);
            expect(rows.map((row) => row.disabledToIndex)).toEqual([300, 300]);
            expect(rows.every((row) => row.disabledToTime?.toISOString() === '2026-01-01T00:03:00.000Z')).toBe(true);
        });

        it('recordNegativeUnlSnapshot records stale absence before an open interval as a conflict', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: validatorIdA, firstSeen: new Date() }]);
            await unl.openNegativeUnl(h.db, [{ validatorMasterKey: validatorIdA, disabledFromIndex: 200 }]);

            await unl.recordNegativeUnlSnapshot(
                h.db,
                negativeUnlSnapshot({
                    ledgerIndex: ledgerIndex(100),
                    entries: [],
                }),
            );

            const interval = firstRow(await h.db.select().from(negativeUnl));
            expect(interval.disabledFromIndex).toBe(200);
            expect(interval.disabledToIndex).toBeNull();
            const event = firstRow(await h.db.select().from(collectorEvent));
            expect(event.kind).toBe('identity_ingestion_rejected');
            expect(event.subject).toBe(validatorIdA);
            expect(event.reason).toBe('negative_unl_conflict');
        });

        it('recordNegativeUnlSnapshot leaves all intervals untouched when the snapshot is stale', async () => {
            await validators.insertValidatorIdentities(h.db, [
                { masterKey: validatorIdA, firstSeen: new Date() },
                { masterKey: validatorIdB, firstSeen: new Date() },
            ]);
            await unl.openNegativeUnl(h.db, [
                { validatorMasterKey: validatorIdA, disabledFromIndex: 100 },
                { validatorMasterKey: validatorIdB, disabledFromIndex: 300 },
            ]);

            await unl.recordNegativeUnlSnapshot(
                h.db,
                negativeUnlSnapshot({
                    ledgerIndex: ledgerIndex(250),
                    entries: [
                        { validatorMasterKey: validatorKey(validatorIdA), firstLedgerSequence: ledgerIndex(100) },
                    ],
                }),
            );

            const intervals = await h.db.select().from(negativeUnl).orderBy(negativeUnl.disabledFromIndex);
            expect(intervals).toHaveLength(2);
            expect(
                intervals.map((row) => [row.validatorMasterKey, row.disabledFromIndex, row.disabledToIndex]),
            ).toEqual([
                [validatorIdA, 100, null],
                [validatorIdB, 300, null],
            ]);
            const event = firstRow(await h.db.select().from(collectorEvent));
            expect(event.subject).toBe(validatorIdB);
            expect(event.reason).toBe('negative_unl_conflict');
        });

        it('recordNegativeUnlSnapshot closes and reopens a gap re-entry for the same validator', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: validatorIdA, firstSeen: new Date() }]);
            await unl.openNegativeUnl(h.db, [{ validatorMasterKey: validatorIdA, disabledFromIndex: 100 }]);

            await unl.recordNegativeUnlSnapshot(
                h.db,
                negativeUnlSnapshot({
                    ledgerIndex: ledgerIndex(250),
                    entries: [
                        { validatorMasterKey: validatorKey(validatorIdA), firstLedgerSequence: ledgerIndex(200) },
                    ],
                }),
            );

            const rows = await h.db.select().from(negativeUnl).orderBy(negativeUnl.disabledFromIndex);
            expect(rows).toHaveLength(2);
            expect(rows[0]).toMatchObject({ disabledFromIndex: 100, disabledToIndex: 200, disabledToTime: null });
            expect(rows[1]).toMatchObject({ disabledFromIndex: 200, disabledToIndex: null });
            expect(rows.filter((row) => row.disabledToIndex === null)).toHaveLength(1);
            expect(
                rows.every((row) => row.disabledToIndex === null || row.disabledToIndex >= row.disabledFromIndex),
            ).toBe(true);
        });

        it('recordNegativeUnlSnapshot records a conflict and leaves the interval untouched', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: validatorIdA, firstSeen: new Date() }]);
            await unl.openNegativeUnl(h.db, [{ validatorMasterKey: validatorIdA, disabledFromIndex: 200 }]);

            await unl.recordNegativeUnlSnapshot(
                h.db,
                negativeUnlSnapshot({
                    observedAt: new Date('2026-01-01T00:04:00.000Z'),
                    entries: [
                        { validatorMasterKey: validatorKey(validatorIdA), firstLedgerSequence: ledgerIndex(100) },
                    ],
                }),
            );

            const interval = firstRow(await h.db.select().from(negativeUnl));
            expect(interval.disabledFromIndex).toBe(200);
            expect(interval.disabledToIndex).toBeNull();
            const event = firstRow(await h.db.select().from(collectorEvent));
            expect(event.kind).toBe('identity_ingestion_rejected');
            expect(event.subject).toBe(validatorIdA);
            expect(event.reason).toBe('negative_unl_conflict');
        });

        it('recordNegativeUnlSnapshot rolls back anchors, intervals, and events when a late open fails', async () => {
            const overflowingLedgerIndex = Number('10000000000000000000') as LedgerIndex;

            await expectRejectsWithCode(
                unl.recordNegativeUnlSnapshot(
                    h.db,
                    negativeUnlSnapshot({
                        entries: [
                            {
                                validatorMasterKey: validatorKey(validatorIdB),
                                firstLedgerSequence: overflowingLedgerIndex,
                            },
                        ],
                    }),
                ),
                '22003',
            );

            expect(await h.db.select().from(validator)).toHaveLength(0);
            expect(await h.db.select().from(negativeUnl)).toHaveLength(0);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('closeNegativeUnl closes the validator open interval', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await unl.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 100 }]);
            await unl.closeNegativeUnl(h.db, {
                validatorMasterKey: 'V1',
                disabledToIndex: 200,
                disabledToTime: new Date(),
            });
            const rows = await h.db.select().from(negativeUnl);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).disabledToIndex).toBe(200);
        });

        it('closeNegativeUnl accepts a null disabled_to_time for gap re-entry closes', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await unl.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 100 }]);

            await unl.closeNegativeUnl(h.db, {
                validatorMasterKey: 'V1',
                disabledToIndex: 200,
                disabledToTime: null,
            });

            const row = firstRow(await h.db.select().from(negativeUnl));
            expect(row.disabledToIndex).toBe(200);
            expect(row.disabledToTime).toBeNull();
        });

        it('openNegativeUnl is idempotent on exact replay but rejects a second open interval', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            const open = { validatorMasterKey: 'V1', disabledFromIndex: 100 };
            await unl.openNegativeUnl(h.db, [open]);
            await unl.openNegativeUnl(h.db, [open]); // exact replay -> no-op
            expect(await h.db.select().from(negativeUnl)).toHaveLength(1);
            await expectRejectsWithCode(
                unl.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 200 }]),
                '23505', // unique_violation (negative_unl_one_open)
            );
        });

        it('closeNegativeUnl touches only the open interval when a closed one already exists', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await unl.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 100 }]);
            await unl.closeNegativeUnl(h.db, {
                validatorMasterKey: 'V1',
                disabledToIndex: 200,
                disabledToTime: new Date(),
            });
            await unl.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 300 }]);
            await unl.closeNegativeUnl(h.db, {
                validatorMasterKey: 'V1',
                disabledToIndex: 400,
                disabledToTime: new Date(),
            });
            const rows = await h.db.select().from(negativeUnl).orderBy(negativeUnl.disabledFromIndex);
            expect(rows.map((r) => [r.disabledFromIndex, r.disabledToIndex])).toEqual([
                [100, 200],
                [300, 400],
            ]);
        });

        it('closeNegativeUnl rejects a backwards close (disabled_to < disabled_from)', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await unl.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 300 }]);
            await expectRejectsWithCode(
                unl.closeNegativeUnl(h.db, {
                    validatorMasterKey: 'V1',
                    disabledToIndex: 200,
                    disabledToTime: new Date(),
                }),
                '23514', // check_violation (negative_unl_interval_order)
            );
        });

        it('closeNegativeUnl rejects a close when no interval is open', async () => {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await expect(
                unl.closeNegativeUnl(h.db, {
                    validatorMasterKey: 'V1',
                    disabledToIndex: 200,
                    disabledToTime: null,
                }),
            ).rejects.toThrow('No open NegativeUNL interval for validator V1');
        });
    });

    describe('crawl runs', () => {
        it('closeOrphanedCrawlsAsInterrupted + insertCrawlStart leaves exactly one open run', async () => {
            const t1 = new Date('2026-04-01T00:00:00.000Z');
            const t2 = new Date('2026-04-01T00:02:00.000Z');
            await crawlRuns.closeOrphanedCrawlsAsInterrupted(h.db, t1);
            await crawlRuns.insertCrawlStart(h.db, t1);
            // A second start without a finish closes the first as interrupted, then opens a new run.
            await crawlRuns.closeOrphanedCrawlsAsInterrupted(h.db, t2);
            await crawlRuns.insertCrawlStart(h.db, t2);
            const rows = await h.db.select().from(crawlRun).orderBy(crawlRun.startedAt);
            expect(rows).toHaveLength(2);
            expect(rows[0]?.result).toBe('interrupted');
            expect(rows[0]?.finishedAt?.toISOString()).toBe(t2.toISOString());
            expect(rows[1]?.finishedAt).toBeNull();
        });

        it('finishCrawlRun closes the requested open run', async () => {
            const startedAt = new Date('2026-04-01T00:00:00.000Z');
            const crawlId = await crawlRuns.insertCrawlStart(h.db, startedAt);
            const result = await crawlRuns.finishCrawlRun(h.db, {
                crawlId,
                finishedAt: new Date('2026-04-01T00:02:00.000Z'),
                nodesDiscovered: 42,
                result: 'success',
            });
            expect(Result.isOk(result)).toBe(true);
            const rows = await h.db.select().from(crawlRun);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).nodesDiscovered).toBe(42);
            expect(firstRow(rows).result).toBe('success');
            expect(firstRow(rows).finishedAt).not.toBeNull();
        });

        it('finishCrawlRun returns a tagged error when no matching run is open', async () => {
            const result = await crawlRuns.finishCrawlRun(h.db, {
                crawlId: crawlRunId(1),
                finishedAt: new Date('2026-04-01T00:02:00.000Z'),
                nodesDiscovered: 1,
                result: 'success',
            });
            expect(Result.isError(result)).toBe(true);
            if (!Result.isError(result)) {
                throw new Error('expected finishCrawlRun to fail');
            }
            expect(result.error).toMatchObject({ _tag: 'CrawlRunNotOpen' });
            expect(await h.db.select().from(crawlRun)).toHaveLength(0);
        });
    });

    describe('ops', () => {
        it('insertObserverStatus appends a heartbeat sample', async () => {
            await ops.insertObserverStatus(h.db, [
                { observedAt: new Date('2026-04-01T00:00:00.000Z'), connectedNodes: 7, version: '1.0.0' },
            ]);
            const rows = await h.db.select().from(observerStatus);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).connectedNodes).toBe(7);
        });

        it('insertCollectorEvents appends diagnostic rows', async () => {
            await ops.insertCollectorEvents(h.db, [
                { observedAt: new Date(), kind: 'ws_reconnect', subject: 'validations', reason: 'timeout' },
            ]);
            const rows = await h.db.select().from(collectorEvent);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).kind).toBe('ws_reconnect');
        });
    });

    describe('stream fact workflows', () => {
        const masterKey = validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf');
        const signingKeyValue = signingKey('n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc');

        it('recordManifestObservations anchors the validator and replays idempotently', async () => {
            const observation = {
                evidence: 'claim' as const,
                masterKey,
                seq: activeManifestSeq(4),
                observedAt: new Date('2026-05-01T00:00:01.000Z'),
                signingKey: signingKeyValue,
                domain: 'example.com',
                revoked: false as const,
            };
            await manifests.recordManifestObservations(h.db, [observation]);
            await manifests.recordManifestObservations(h.db, [observation]);

            expect(await h.db.select().from(validator)).toHaveLength(1);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).signingKey).toBe('n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc');
            expect(firstRow(rows).domain).toBe('example.com');
            expect(firstRow(rows).revoked).toBe(false);
        });

        it('recordManifestObservations stores a revocation with a null signing key', async () => {
            await manifests.recordManifestObservations(h.db, [
                {
                    evidence: 'claim',
                    masterKey,
                    seq: revocationManifestSeq(),
                    observedAt: new Date('2026-05-01T00:00:02.000Z'),
                    signingKey: null,
                    domain: null,
                    revoked: true,
                },
            ]);

            const row = firstRow(await h.db.select().from(manifest));
            expect(row.seq).toBe(0xffffffff);
            expect(row.signingKey).toBeNull();
            expect(row.revoked).toBe(true);
        });

        it('recordValidatorStatusObservations anchors validators and appends only changed versions', async () => {
            const first = {
                validatorMasterKey: masterKey,
                changedAt: new Date('2026-05-01T00:00:03.000Z'),
                version: serverVersion('1'),
                flagLedgerIndex: ledgerIndex(256),
            };
            await validators.recordValidatorStatusObservations(h.db, [
                first,
                { ...first, changedAt: new Date('2026-05-01T00:00:04.000Z'), flagLedgerIndex: ledgerIndex(512) },
                {
                    ...first,
                    changedAt: new Date('2026-05-01T00:00:05.000Z'),
                    version: serverVersion('2'),
                    flagLedgerIndex: ledgerIndex(768),
                },
            ]);

            const rows = await h.db.select().from(validatorStatus).orderBy(validatorStatus.flagLedgerIndex);
            expect(rows).toHaveLength(2);
            expect(rows.map((row) => row.version)).toEqual(['1', '2']);
        });

        it('recordValidatorStatusObservations is idempotent on exact replay', async () => {
            const first = {
                validatorMasterKey: masterKey,
                changedAt: new Date('2026-05-01T00:00:03.000Z'),
                version: serverVersion('1'),
                flagLedgerIndex: ledgerIndex(256),
            };
            await validators.recordValidatorStatusObservations(h.db, [first]);
            await validators.recordValidatorStatusObservations(h.db, [first]);
            const rows = await h.db.select().from(validatorStatus);
            expect(rows).toHaveLength(1);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('recordValidatorStatusObservations records an in-batch same-flag version conflict', async () => {
            const base = {
                validatorMasterKey: masterKey,
                flagLedgerIndex: ledgerIndex(512),
            };
            await validators.recordValidatorStatusObservations(h.db, [
                { ...base, changedAt: new Date('2026-05-01T00:00:03.000Z'), version: serverVersion('1') },
                { ...base, changedAt: new Date('2026-05-01T00:00:04.000Z'), version: serverVersion('9') },
            ]);
            const rows = await h.db.select().from(validatorStatus);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).version).toBe('1');
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('validator_status_conflict');
        });

        it('recordValidatorStatusObservations keeps both rows when one changedAt spans two flag ledgers', async () => {
            const changedAt = new Date('2026-05-01T00:00:03.000Z');
            // A changed version at flag 256 then flag 512 both carry the same changedAt. The flag ledger
            // is the row identity now, so both rows survive instead of colliding on a shared changed_at.
            await validators.recordValidatorStatusObservations(h.db, [
                {
                    validatorMasterKey: masterKey,
                    changedAt,
                    version: serverVersion('1'),
                    flagLedgerIndex: ledgerIndex(256),
                },
                {
                    validatorMasterKey: masterKey,
                    changedAt,
                    version: serverVersion('2'),
                    flagLedgerIndex: ledgerIndex(512),
                },
            ]);
            const rows = await h.db.select().from(validatorStatus).orderBy(validatorStatus.flagLedgerIndex);
            expect(rows.map((r) => [r.flagLedgerIndex, r.version])).toEqual([
                [256, '1'],
                [512, '2'],
            ]);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
        });

        it('recordValidatorStatusObservations rejects conflicting versions for the same flag ledger', async () => {
            const first = {
                validatorMasterKey: masterKey,
                changedAt: new Date('2026-05-01T00:00:03.000Z'),
                version: serverVersion('1'),
                flagLedgerIndex: ledgerIndex(256),
            };
            await validators.recordValidatorStatusObservations(h.db, [first]);

            await validators.recordValidatorStatusObservations(h.db, [
                {
                    ...first,
                    changedAt: new Date('2026-05-01T00:00:04.000Z'),
                    version: serverVersion('2'),
                },
            ]);
            const rows = await h.db.select().from(validatorStatus);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).version).toBe('1');
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('validator_status_conflict');
        });

        it('recordAmendmentVoteObservations interns amendments and anchors the validator', async () => {
            await amendments.recordAmendmentVoteObservations(h.db, [
                {
                    validatorMasterKey: masterKey,
                    flagLedgerIndex: ledgerIndex(256),
                    changedAt: new Date('2026-05-01T00:00:03.000Z'),
                    amendmentIds: [amendmentId(amendmentIdA)],
                },
            ]);

            expect(await h.db.select().from(amendment)).toHaveLength(1);
            expect(await h.db.select().from(validator)).toHaveLength(1);
            const headers = await h.db.select().from(amendmentVote);
            expect(headers).toHaveLength(1);
            expect(firstRow(headers).flagLedgerIndex).toBe(256);
            const entries = await h.db.select().from(amendmentVoteEntry);
            expect(entries).toHaveLength(1);
            expect(firstRow(entries).amendmentId).toBe(amendmentIdA);
        });

        it('recordObserverStatusObservations appends heartbeat samples first-write-wins', async () => {
            const observedAt = new Date('2026-05-01T00:00:03.000Z');
            const sample = {
                observedAt,
                connectedNodes: 3,
                ledgerStreamLastMsg: observedAt,
                validationsStreamLastMsg: null,
                manifestsStreamLastMsg: null,
                version: '1.0.0',
            };
            await ops.recordObserverStatusObservations(h.db, [sample]);
            await ops.recordObserverStatusObservations(h.db, [{ ...sample, connectedNodes: 9 }]);

            const rows = await h.db.select().from(observerStatus);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).connectedNodes).toBe(3);
            expect(firstRow(rows).ledgerStreamLastMsg?.toISOString()).toBe('2026-05-01T00:00:03.000Z');
        });
    });
});
