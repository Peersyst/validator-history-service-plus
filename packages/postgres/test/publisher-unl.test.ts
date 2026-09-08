import { createHash } from 'node:crypto';
import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import {
    decodePublicKey,
    encodePublicKey,
    parseNodePublicKey,
    parsePublisherSigningPublicKey,
    Result,
    type UnlSnapshotObservation,
} from '@vhs-plus/domain';
import { eq } from 'drizzle-orm';
import { PublisherManifestConflictError, UnlSequenceConflictError } from '../src/errors.ts';
import * as manifests from '../src/repositories/manifests.ts';
import * as publisherUnlRepository from '../src/repositories/publisher-unl.ts';
import { recordValidationObservations, recordValidatorStatusObservations } from '../src/repositories/validators.ts';
import { recordAmendmentVoteObservations } from '../src/repositories/amendments.ts';
import { recordNegativeUnlSnapshot } from '../src/repositories/negative-unl.ts';
import {
    collectorEvent,
    amendmentVoteEntry,
    manifest,
    manifestFirstRelay,
    negativeUnl,
    validation,
    validatorStatus,
    publisher,
    publisherManifest,
    unlList,
    unlListEntry,
    unlListEntryCurrent,
    unlValidatorCurrent,
    validator,
} from '../src/schema/index.ts';
import {
    activeManifestSeq,
    amendmentId,
    ledgerHash,
    ledgerIndex,
    serverVersion,
    manifestSeq,
    publisherKey,
    signingKey,
    unlListSeq,
    validatorKey,
} from './support/repository-fixtures.ts';
import {
    deferred,
    describeDb,
    firstRow,
    startTestDb,
    truncateAll,
    waitForConcurrentLockWait,
    type TestDb,
} from './support/pg.ts';

const publisherIdA = `ED${'1'.repeat(64)}`;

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

describeDb('publisher UNL', () => {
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

    it('keeps full ML-DSA keys through UNL and validator fact workflows', async () => {
        const hex = (label: string) =>
            createHash('shake256', { outputLength: 1312 }).update(label).digest('hex').toUpperCase();
        const base58 = (label: string) => {
            const decoded = decodePublicKey(hex(label), 'hex');
            if (Result.isError(decoded)) throw decoded.error;
            return encodePublicKey(decoded.value, 'base58');
        };
        const publisherId = publisherKey(hex('publisher'));
        const publisherSigning = parsePublisherSigningPublicKey(hex('publisher signing'));
        if (Result.isError(publisherSigning)) throw publisherSigning.error;
        const masterKey = validatorKey(base58('validator'));
        const validatorSigning = signingKey(base58('validator signing'));
        const base = unlSnapshot('https://publisher.example/vl.json');
        const snapshot: UnlSnapshotObservation = {
            ...base,
            publisherPublicKey: publisherId,
            publisherManifest: {
                ...base.publisherManifest,
                publisherPublicKey: publisherId,
                signingKey: publisherSigning.value,
            },
            entries: [
                {
                    validatorMasterKey: masterKey,
                    manifest: {
                        evidence: 'verified',
                        masterKey,
                        signingKey: validatorSigning,
                        seq: activeManifestSeq(1),
                        revoked: false,
                        domain: 'validator.example',
                        manifestHex: 'AB'.repeat(8000),
                    },
                },
            ],
        };
        await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, snapshot);
        await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, snapshot);
        expect(await h.db.select().from(publisher)).toEqual([
            { publisherId, name: base.publisherName, uri: base.sourceUri },
        ]);
        expect(await h.db.select().from(publisherManifest)).toMatchObject([
            { publisherId, signingKey: publisherSigning.value },
        ]);
        expect(await h.db.select().from(manifest)).toMatchObject([
            { masterKey, signingKey: validatorSigning, manifestHex: 'AB'.repeat(8000) },
        ]);
        expect(await manifests.loadSigningKeyResolverSnapshot(h.db)).toMatchObject([
            { masterKey, signingKey: validatorSigning, seq: 1 },
        ]);
        expect(await h.db.select().from(unlListEntryCurrent)).toEqual([
            { publisherId, listSequence: 1, validatorMasterKey: masterKey, validatorManifestSeq: 1 },
        ]);
        expect(await h.db.select().from(unlValidatorCurrent)).toEqual([{ validatorMasterKey: masterKey }]);
        expect(await h.db.select().from(unlListEntry)).toHaveLength(1);
        await expect(
            publisherUnlRepository.recordPublisherUnlSnapshot(h.db, { ...snapshot, listSequence: unlListSeq(2) }),
        ).rejects.toThrow(UnlSequenceConflictError);
        expect(await h.db.select().from(unlList)).toHaveLength(1);

        const validations = ['A', 'B'].map((hash) => ({
            validatorMasterKey: masterKey,
            ledgerIndex: ledgerIndex(90000127),
            ledgerHash: ledgerHash(hash.repeat(64)),
            status: 'full' as const,
            signingTime: base.acceptedAt,
            arrivalTime: base.acceptedAt,
        }));
        await recordValidationObservations(h.db, validations, { observedAt: base.acceptedAt });
        await recordValidationObservations(h.db, validations, { observedAt: base.acceptedAt });
        expect(await h.db.select().from(validation)).toMatchObject([
            { validatorMasterKey: masterKey, status: 'full' },
            { validatorMasterKey: masterKey, status: 'full' },
        ]);
        await recordValidatorStatusObservations(h.db, [
            {
                validatorMasterKey: masterKey,
                flagLedgerIndex: ledgerIndex(90000128),
                changedAt: base.acceptedAt,
                version: serverVersion('1745990418282389504'),
            },
        ]);
        await recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey: masterKey,
                flagLedgerIndex: ledgerIndex(90000128),
                changedAt: base.acceptedAt,
                amendmentIds: [amendmentId('D'.repeat(64))],
            },
        ]);
        expect(await h.db.select().from(validatorStatus)).toMatchObject([{ masterKey }]);
        expect(await h.db.select().from(amendmentVoteEntry)).toMatchObject([
            { validatorMasterKey: masterKey, amendmentId: 'D'.repeat(64) },
        ]);
        await recordNegativeUnlSnapshot(h.db, {
            ledgerIndex: ledgerIndex(90000128),
            ledgerCloseTime: base.acceptedAt,
            observedAt: base.acceptedAt,
            entries: [{ validatorMasterKey: masterKey, firstLedgerSequence: ledgerIndex(90000100) }],
        });
        await recordNegativeUnlSnapshot(h.db, {
            ledgerIndex: ledgerIndex(90000384),
            ledgerCloseTime: base.acceptedAt,
            observedAt: base.acceptedAt,
            entries: [],
        });
        expect(await h.db.select().from(negativeUnl)).toMatchObject([
            { validatorMasterKey: masterKey, disabledToIndex: 90000384 },
        ]);
        const relay = parseNodePublicKey(base58('relay node'));
        if (Result.isError(relay)) throw relay.error;
        const entry = snapshot.entries[0];
        if (entry?.manifest == null) throw new Error('Expected validator manifest');
        await manifests.recordManifestFacts(h.db, [
            {
                manifest: { ...entry.manifest, observedAt: base.acceptedAt },
                reportingNodePublicKey: relay.value,
            },
        ]);
        expect(await h.db.select().from(manifestFirstRelay)).toMatchObject([
            { masterKey, reportingNodePublicKey: relay.value },
        ]);
    }, 30_000);

    it('upsertPublishers updates non-null uri and name on conflict', async () => {
        await publisherUnlRepository.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'a', name: 'one' }]);
        await publisherUnlRepository.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'b', name: null }]);
        const rows = await h.db.select().from(publisher).where(eq(publisher.publisherId, publisherIdA));
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).uri).toBe('b');
        expect(firstRow(rows).name).toBe('one');
    });

    it('upsertPublishers merges in-batch duplicate keys before writing', async () => {
        await publisherUnlRepository.upsertPublishers(h.db, [
            { publisherId: publisherIdA, uri: 'a', name: null },
            { publisherId: publisherIdA, uri: null, name: 'one' },
        ]);
        const rows = await h.db.select().from(publisher).where(eq(publisher.publisherId, publisherIdA));
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).uri).toBe('a');
        expect(firstRow(rows).name).toBe('one');
    });

    it('appendPublisherManifests is idempotent on identical same-seq evidence', async () => {
        await publisherUnlRepository.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'u', name: 'n' }]);
        const row = publisherManifestRow(1);
        await publisherUnlRepository.appendPublisherManifests(h.db, [row, { ...row }]);
        // A replay of the exact same evidence for the same (publisher_id, seq) is a no-op.
        await publisherUnlRepository.appendPublisherManifests(h.db, [publisherManifestRow(1)]);
        expect(await h.db.select().from(publisherManifest)).toHaveLength(1);
    });

    it('appendPublisherManifests replays an exact row when revoked uses its database default', async () => {
        await publisherUnlRepository.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'u', name: 'n' }]);
        const fixture = publisherManifestRow(1);
        const row = {
            publisherId: fixture.publisherId,
            seq: fixture.seq,
            observedAt: fixture.observedAt,
            signingKey: fixture.signingKey,
            domain: fixture.domain,
            manifestHex: fixture.manifestHex,
        };

        await publisherUnlRepository.appendPublisherManifests(h.db, [row]);
        await expect(publisherUnlRepository.appendPublisherManifests(h.db, [row])).resolves.toBeUndefined();

        const rows = await h.db.select().from(publisherManifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).revoked).toBe(false);
    });

    it('appendPublisherManifests rejects divergent same-key evidence in both input orders', async () => {
        await publisherUnlRepository.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'u', name: 'n' }]);
        const exact = publisherManifestRow(1);
        const divergent = { ...exact, manifestHex: 'forked' };

        await expect(publisherUnlRepository.appendPublisherManifests(h.db, [divergent, exact])).rejects.toThrow(
            PublisherManifestConflictError,
        );
        await expect(publisherUnlRepository.appendPublisherManifests(h.db, [exact, divergent])).rejects.toThrow(
            PublisherManifestConflictError,
        );
        expect(await h.db.select().from(publisherManifest)).toHaveLength(0);
    });

    it('appendPublisherManifests lets a surrounding transaction roll back before dependent writes', async () => {
        const exact = publisherManifestRow(1);
        const divergent = { ...exact, manifestHex: 'forked' };

        await expect(
            h.db.transaction(async (tx) => {
                await publisherUnlRepository.upsertPublishers(tx, [{ publisherId: publisherIdA, uri: 'u', name: 'n' }]);
                await publisherUnlRepository.appendPublisherManifests(tx, [exact, divergent]);
            }),
        ).rejects.toThrow(PublisherManifestConflictError);

        expect(await h.db.select().from(publisher)).toHaveLength(0);
        expect(await h.db.select().from(publisherManifest)).toHaveLength(0);
    });

    it('appendPublisherManifests classifies a concurrently committed winner', async () => {
        await publisherUnlRepository.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'u', name: 'n' }]);
        const winner = publisherManifestRow(1);
        const winnerWritten = deferred();
        const releaseWinner = deferred();
        const winnerTransaction = h.db.transaction(async (tx) => {
            await publisherUnlRepository.appendPublisherManifests(tx, [winner]);
            winnerWritten.resolve();
            await releaseWinner.promise;
        });
        await winnerWritten.promise;

        const conflictingWrite = publisherUnlRepository.appendPublisherManifests(h.db, [
            { ...winner, manifestHex: 'forked' },
        ]);
        await waitForConcurrentLockWait(h.db);
        releaseWinner.resolve();

        await winnerTransaction;
        await expect(conflictingWrite).rejects.toThrow(PublisherManifestConflictError);
        expect(await h.db.select().from(publisherManifest)).toEqual([
            expect.objectContaining({ manifestHex: winner.manifestHex }),
        ]);
    });

    it('appendPublisherManifests raises the tagged conflict when same-seq evidence diverges', async () => {
        await publisherUnlRepository.upsertPublishers(h.db, [{ publisherId: publisherIdA, uri: 'u', name: 'n' }]);
        await publisherUnlRepository.appendPublisherManifests(h.db, [publisherManifestRow(1)]);
        await expect(
            publisherUnlRepository.appendPublisherManifests(h.db, [
                { ...publisherManifestRow(1), manifestHex: 'forked' },
            ]),
        ).rejects.toThrow(PublisherManifestConflictError);
    });

    it('recordPublisherUnlSnapshot treats the same list from a different source URI as replay', async () => {
        await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, unlSnapshot('https://example.test/unl'));
        await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, unlSnapshot('https://mirror.example.test/unl'));

        const rows = await h.db.select().from(unlList);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).sourceUri).toBe('https://example.test/unl');
    });

    it('recordPublisherUnlSnapshot throws the tagged conflict when publisher manifest evidence diverges', async () => {
        await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, unlSnapshot('https://example.test/unl'));

        const diverged = unlSnapshot('https://example.test/unl');
        await expect(
            publisherUnlRepository.recordPublisherUnlSnapshot(h.db, {
                ...diverged,
                listSequence: unlListSeq(2),
                publisherManifest: { ...diverged.publisherManifest, manifestHex: 'publisher-manifest-1-forked' },
            }),
        ).rejects.toThrow(PublisherManifestConflictError);
    });

    it('recordPublisherUnlSnapshot raises the tagged UNL sequence conflict when list evidence diverges', async () => {
        await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, unlSnapshot('https://example.test/unl'));

        // Same publisher and list sequence, identical manifest evidence (so the manifest replay
        // check passes), but a different signed blob: the list-row replay check must reject it as a
        // sequence conflict rather than swallowing the divergence via onConflictDoNothing. The
        // diverging snapshot also carries a new validator entry to prove the whole tx rolls back.
        const newValidator = validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf');
        const diverged = unlSnapshot('https://example.test/unl');
        await expect(
            publisherUnlRepository.recordPublisherUnlSnapshot(h.db, {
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
            await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, {
                ...first,
                listSequence: unlListSeq(firstSequence),
            });

            const conflicting = unlSnapshot('https://example.test/unl');
            await expect(
                publisherUnlRepository.recordPublisherUnlSnapshot(h.db, {
                    ...conflicting,
                    listSequence: unlListSeq(conflictingSequence),
                    entries: [{ validatorMasterKey: newValidator, manifest: null }],
                }),
            ).rejects.toThrow(UnlSequenceConflictError);

            const lists = await h.db.select().from(unlList);
            expect(lists).toHaveLength(1);
            expect(firstRow(lists).listSequence).toBe(firstSequence);
            expect(await h.db.select().from(unlListEntry)).toHaveLength(0);
            expect(await h.db.select().from(validator).where(eq(validator.masterKey, newValidatorValue))).toHaveLength(
                0,
            );
            await truncateAll(h.db);
        }
    });

    it('recordPublisherUnlSnapshot classifies a concurrent primary-key winner', async () => {
        const snapshot = unlSnapshot('https://example.test/unl');
        await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, snapshot);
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

        const conflictingWrite = publisherUnlRepository.recordPublisherUnlSnapshot(h.db, {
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
        await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, snapshot);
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

        const conflictingWrite = publisherUnlRepository.recordPublisherUnlSnapshot(h.db, {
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

        const accepted = await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, {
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

        const accepted = await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, {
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
        // across batches. 'n94Dw...' sorts before 'n9Jqf...'.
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
            const accepted = await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, {
                ...snapshot,
                listSequence: unlListSeq(index),
                blobSha256: String(index).repeat(64),
                signature: `SIGNATURE-${index}`,
                entries: entries.map((entry) => ({ validatorMasterKey: masterKey, manifest: entry })),
            });

            expect(accepted).toEqual([{ ...exact, observedAt: snapshot.acceptedAt }]);
            const persistedEntries = await h.db.select().from(unlListEntry).where(eq(unlListEntry.listSequence, index));
            expect(persistedEntries).toHaveLength(1);
            expect(firstRow(persistedEntries).validatorManifestSeq).toBe(7);
        }
    });

    it('recordPublisherUnlSnapshot nulls only the manifest link when embedded manifest evidence conflicts', async () => {
        const masterValue = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
        const masterKey = validatorKey(masterValue);
        const seq = activeManifestSeq(8);
        // The persisted evidence must sort canonically ahead of the embedded conflict so it stays
        // the winner and the embedded manifest is the rejected candidate whose link is nulled.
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

        const accepted = await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, {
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

        const accepted = await publisherUnlRepository.recordPublisherUnlSnapshot(h.db, {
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
});
