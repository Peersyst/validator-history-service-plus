import { it, expect, beforeAll, afterAll, afterEach } from '@jest/globals';
import { eq } from 'drizzle-orm';
import {
    classifyManifestSequence,
    nodePublicKeyToString,
    parseAmendmentId,
    parseLedgerHash,
    parseLedgerIndex,
    parseManifestSequence,
    parseNodePublicKey,
    parsePublisherMasterPublicKey,
    parseUnlListSequence,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    Result,
    type AmendmentFeatureSnapshotObservation,
    type LedgerHash,
    type NegativeUnlSnapshotObservation,
    type UnlSnapshotObservation,
} from '@vhs-plus/domain';
import { FactType, queuedFact, type FactForType } from '@vhs-plus/facts';
import { createPostgresStore, type ObserverStore } from '../src/index.ts';
import { describeDb, expectRejectsWithCode, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';
import {
    collectorEvent,
    crawlRun,
    ledger,
    ledgerBranch,
    node,
    nodeConnectionSession,
    nodeEndpoint,
    nodeEndpointChange,
    nodeState,
    nodeVersion,
    amendment,
    amendmentStatus,
    publisherManifest,
    negativeUnl,
    unlList,
    validation,
    validator,
} from '../src/schema/index.ts';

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

function amendmentId(value: string) {
    const result = parseAmendmentId(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function nodeKey(value: string) {
    const result = parseNodePublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function nodeKeyBytes(fillByte: number) {
    const bytes = new Uint8Array(33).fill(fillByte);
    bytes[0] = 0x02;
    return nodeKey(Buffer.from(bytes).toString('base64'));
}

// Captured from the public validations stream of a real node.
const capturedMasterKey = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';

function validatorKey(value: string) {
    const result = parseValidatorMasterPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function validatorSigningKey(value: string) {
    const result = parseValidatorSigningPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function ledgerFact(
    payload: FactForType<typeof FactType.ledgerBranch>['payload'],
): FactForType<typeof FactType.ledgerBranch> {
    return queuedFact.ledgerBranch(payload);
}

function validationFact(
    payload: FactForType<typeof FactType.validation>['payload'],
): FactForType<typeof FactType.validation> {
    return queuedFact.validation(payload);
}

function manifestFact(
    manifest: FactForType<typeof FactType.manifest>['payload']['manifest'],
): FactForType<typeof FactType.manifest> {
    return queuedFact.manifest({ manifest, reportingNodePublicKey: null });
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

const publisherIdValue = `ED${'1'.repeat(64)}`;
const amendmentIdValue = 'A'.repeat(64);

function publisherKey(value: string) {
    const result = parsePublisherMasterPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function unlListSeq(value: number) {
    const result = parseUnlListSequence(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function unlSnapshot(over: Partial<UnlSnapshotObservation> = {}): UnlSnapshotObservation {
    const acceptedAt = new Date('2026-01-01T00:00:00.000Z');
    return {
        publisherPublicKey: publisherKey(publisherIdValue),
        publisherName: 'Example Publisher',
        sourceUri: 'https://example.test/unl',
        listSequence: unlListSeq(1),
        version: 1,
        effectiveTime: null,
        expirationTime: new Date('2027-01-01T00:00:00.000Z'),
        acceptedAt,
        blob: Buffer.from('{"sequence":1,"validators":[]}').toString('base64'),
        blobSha256: '1'.padStart(64, 'A').slice(0, 64),
        signature: 'ABCD',
        publisherManifest: {
            publisherPublicKey: publisherKey(publisherIdValue),
            seq: manifestSeq(1),
            observedAt: acceptedAt,
            signingKey: null,
            domain: null,
            revoked: false,
            manifestHex: 'publisher-manifest-1',
        },
        entries: [],
        ...over,
    };
}

function negativeUnlSnapshot(over: Partial<NegativeUnlSnapshotObservation> = {}): NegativeUnlSnapshotObservation {
    return {
        ledgerIndex: ledgerIndex(200),
        ledgerCloseTime: new Date('2026-01-01T00:01:00.000Z'),
        observedAt: new Date('2026-01-01T00:01:01.000Z'),
        entries: [
            {
                validatorMasterKey: validatorKey(capturedMasterKey),
                firstLedgerSequence: ledgerIndex(100),
            },
        ],
        ...over,
    };
}

function featureSnapshot(over: Partial<AmendmentFeatureSnapshotObservation> = {}): AmendmentFeatureSnapshotObservation {
    return {
        observedAt: new Date('2026-02-01T00:00:00.000Z'),
        amendments: [
            {
                amendmentId: amendmentId(amendmentIdValue),
                name: 'Known Feature',
                enabled: false,
                majorityAt: null,
            },
        ],
        ...over,
    };
}

describeDb('observer store', () => {
    let h: TestDb;
    let store: ObserverStore;

    beforeAll(async () => {
        h = await startTestDb();
        store = createPostgresStore(h.connectionString);
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
    });

    afterAll(async () => {
        try {
            await store?.close();
        } finally {
            await h?.stop();
        }
    });

    it('exposes a queued fact persistence seam for corroborated ledger branches', async () => {
        const payload = {
            ledgerIndex: ledgerIndex(10),
            ledgerHash: ledgerHash('A'.repeat(64)),
            closeTime: new Date('2026-01-01T00:00:01.000Z'),
            txnCount: 3,
            firstCorroboratedAt: new Date('2026-01-01T00:00:03.000Z'),
        };

        await store.persistFactBatch({ factType: FactType.ledgerBranch, facts: [ledgerFact(payload)] });
        await store.persistFactBatch({ factType: FactType.ledgerBranch, facts: [ledgerFact(payload)] });

        expect(await h.db.select().from(ledger)).toHaveLength(1);
        expect(await h.db.select().from(ledgerBranch)).toHaveLength(1);
        expect(await h.db.select().from(validation)).toHaveLength(0);
    });

    it('persists validation facts and creates validator anchors', async () => {
        await store.persistFactBatch({
            factType: FactType.validation,
            facts: [
                validationFact({
                    validatorMasterKey: validatorKey(capturedMasterKey),
                    ledgerIndex: ledgerIndex(10),
                    ledgerHash: ledgerHash('A'.repeat(64)),
                    status: 'full',
                    signingTime: null,
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                }),
            ],
        });
        await store.persistFactBatch({
            factType: FactType.validation,
            facts: [
                validationFact({
                    validatorMasterKey: validatorKey(capturedMasterKey),
                    ledgerIndex: ledgerIndex(10),
                    ledgerHash: ledgerHash('A'.repeat(64)),
                    status: 'full',
                    signingTime: null,
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                }),
            ],
        });

        expect(await h.db.select().from(validator)).toHaveLength(1);
        expect(await h.db.select().from(validation)).toHaveLength(1);
    });

    it('uses the earliest arrival time in the batch for a new validator anchor', async () => {
        await store.persistFactBatch({
            factType: FactType.validation,
            facts: [
                validationFact({
                    validatorMasterKey: validatorKey(capturedMasterKey),
                    ledgerIndex: ledgerIndex(11),
                    ledgerHash: ledgerHash('B'.repeat(64)),
                    status: 'full',
                    signingTime: null,
                    arrivalTime: new Date('2026-01-01T00:00:03.000Z'),
                }),
                validationFact({
                    validatorMasterKey: validatorKey(capturedMasterKey),
                    ledgerIndex: ledgerIndex(10),
                    ledgerHash: ledgerHash('A'.repeat(64)),
                    status: 'full',
                    signingTime: null,
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                }),
            ],
        });

        const row = firstRow(await h.db.select().from(validator).where(eq(validator.masterKey, capturedMasterKey)));
        expect(row.firstSeen.toISOString()).toBe('2026-01-01T00:00:02.000Z');
    });

    it('persists collector event facts', async () => {
        const observedAt = new Date('2026-01-01T00:00:05.000Z');
        await store.persistFactBatch({
            factType: FactType.collectorEvent,
            facts: [
                {
                    factType: FactType.collectorEvent,
                    payload: {
                        observedAt,
                        kind: 'writer_backpressure',
                        subject: 'sample',
                        reason: 'buffer_over_capacity',
                        count: 7,
                    },
                },
            ],
        });

        const rows = await h.db.select().from(collectorEvent);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).kind).toBe('writer_backpressure');
        expect(firstRow(rows).reason).toBe('buffer_over_capacity');
        expect(firstRow(rows).count).toBe(7);
    });

    it('persists dedicated UNL probe result facts through the store facade', async () => {
        const observedAt = new Date('2026-01-01T00:00:06.000Z');
        await store.persistFactBatch({
            factType: FactType.unlProbeResult,
            facts: [
                {
                    factType: FactType.unlProbeResult,
                    payload: {
                        observedAt,
                        kind: 'unl_probe_result',
                        subject: 'https://publisher.example/',
                        ledgerIndex: null,
                        reason: 'cancel',
                        count: null,
                    },
                },
            ],
        });

        expect(await h.db.select().from(collectorEvent)).toEqual([
            expect.objectContaining({
                observedAt,
                kind: 'unl_probe_result',
                subject: 'https://publisher.example/',
                ledgerIndex: null,
                reason: 'cancel',
                count: null,
            }),
        ]);
    });

    it('loadSigningKeyResolverSnapshot includes the latest revoked row as a signing-key-less fence', async () => {
        const master = validatorKey(capturedMasterKey);
        await store.persistFactBatch({
            factType: FactType.manifest,
            facts: [
                manifestFact({
                    evidence: 'verified',
                    masterKey: master,
                    seq: revocationManifestSeq(),
                    observedAt: new Date('2026-05-01T00:01:00.000Z'),
                    signingKey: null,
                    domain: null,
                    revoked: true,
                    manifestHex: 'revocation-manifest-hex',
                }),
            ],
        });

        const snapshot = await store.identity.loadSigningKeyResolverSnapshot();
        if (Result.isError(snapshot)) {
            throw snapshot.error;
        }
        const row = snapshot.value.find((r) => r.masterKey === capturedMasterKey);
        expect(row).toMatchObject({
            masterKey: capturedMasterKey,
            signingKey: null,
            seq: 0xffffffff,
            domain: null,
            revoked: true,
            manifestHex: 'revocation-manifest-hex',
        });
    });

    it('loadSigningKeyResolverSnapshot ignores blobless stream manifest rows', async () => {
        const master = validatorKey(capturedMasterKey);
        await store.persistFactBatch({
            factType: FactType.manifest,
            facts: [
                manifestFact({
                    evidence: 'claim',
                    masterKey: master,
                    seq: activeManifestSeq(5),
                    observedAt: new Date('2026-05-01T00:02:00.000Z'),
                    signingKey: validatorSigningKey('n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc'),
                    domain: null,
                    revoked: false,
                }),
            ],
        });

        const snapshot = await store.identity.loadSigningKeyResolverSnapshot();
        if (Result.isError(snapshot)) {
            throw snapshot.error;
        }
        const row = snapshot.value.find((r) => r.masterKey === capturedMasterKey);
        expect(row).toBeUndefined();
    });

    it('loadSigningKeyResolverSnapshot keeps an older verified row over a newer blobless row', async () => {
        const master = validatorKey(capturedMasterKey);
        const signing = validatorSigningKey('n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc');
        await store.persistFactBatch({
            factType: FactType.manifest,
            facts: [
                manifestFact({
                    evidence: 'verified',
                    masterKey: master,
                    seq: activeManifestSeq(4),
                    observedAt: new Date('2026-05-01T00:03:00.000Z'),
                    signingKey: signing,
                    domain: null,
                    revoked: false,
                    manifestHex: 'verified-manifest-hex',
                }),
                manifestFact({
                    evidence: 'claim',
                    masterKey: master,
                    seq: activeManifestSeq(5),
                    observedAt: new Date('2026-05-01T00:04:00.000Z'),
                    signingKey: signing,
                    domain: null,
                    revoked: false,
                }),
            ],
        });

        const snapshot = await store.identity.loadSigningKeyResolverSnapshot();
        if (Result.isError(snapshot)) {
            throw snapshot.error;
        }
        const row = snapshot.value.find((r) => r.masterKey === capturedMasterKey);
        expect(row).toMatchObject({
            masterKey: capturedMasterKey,
            signingKey: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
            seq: 4,
        });
    });

    it('unl store records a snapshot and treats a same-sequence replay as a no-op', async () => {
        const first = await store.publisherUnl.recordPublisherUnlSnapshot(unlSnapshot());
        expect(Result.isOk(first)).toBe(true);
        const replay = await store.publisherUnl.recordPublisherUnlSnapshot(
            unlSnapshot({ sourceUri: 'https://mirror.test/unl' }),
        );
        expect(Result.isOk(replay)).toBe(true);
        expect(await h.db.select().from(validator)).toHaveLength(0); // no entries, so no anchors
    });

    it('unl store facade returns the verified embedded manifests accepted for cache warming', async () => {
        const acceptedAt = new Date('2026-01-01T00:00:00.000Z');
        const masterKey = validatorKey(capturedMasterKey);
        const embeddedManifest = {
            evidence: 'verified' as const,
            masterKey,
            seq: activeManifestSeq(2),
            signingKey: validatorSigningKey('n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc'),
            domain: 'validator.example',
            revoked: false as const,
            manifestHex: 'VERIFIED-MANIFEST',
        };
        const recorded = await store.publisherUnl.recordPublisherUnlSnapshot(
            unlSnapshot({
                acceptedAt,
                entries: [{ validatorMasterKey: masterKey, manifest: embeddedManifest }],
            }),
        );

        if (Result.isError(recorded)) {
            throw recorded.error;
        }
        expect(recorded.value).toEqual([{ ...embeddedManifest, observedAt: acceptedAt }]);
    });

    it('unl store maps a divergent same-sequence snapshot to a tagged UnlSequenceConflict result', async () => {
        const first = await store.publisherUnl.recordPublisherUnlSnapshot(unlSnapshot());
        if (Result.isError(first)) {
            throw first.error;
        }

        // Same publisher and list sequence, identical manifest, but a divergent signed blob: the store
        // facade must surface this as the tagged UnlSequenceConflict (not a generic PostgresOperationFailed),
        // which the observer maps to the unl_sequence_conflict collector event.
        const conflict = await store.publisherUnl.recordPublisherUnlSnapshot(
            unlSnapshot({ blobSha256: 'B'.repeat(64), signature: 'DIVERGENT' }),
        );
        expect(Result.isError(conflict)).toBe(true);
        if (!Result.isError(conflict)) {
            throw new Error('expected a UNL sequence conflict');
        }
        expect(conflict.error).toMatchObject({ _tag: 'UnlSequenceConflict', listSequence: 1 });
        // The conflicting write rolled back, leaving the first snapshot's signed blob intact.
        const rows = await h.db.select().from(unlList);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).signature).toBe('ABCD');
    });

    it('unl store maps blob reuse under another sequence to a tagged UnlSequenceConflict result', async () => {
        const first = await store.publisherUnl.recordPublisherUnlSnapshot(unlSnapshot());
        if (Result.isError(first)) {
            throw first.error;
        }

        const conflict = await store.publisherUnl.recordPublisherUnlSnapshot(
            unlSnapshot({ listSequence: unlListSeq(2) }),
        );

        expect(Result.isError(conflict)).toBe(true);
        if (!Result.isError(conflict)) {
            throw new Error('expected a UNL sequence conflict');
        }
        expect(conflict.error).toMatchObject({ _tag: 'UnlSequenceConflict', listSequence: 2 });
        expect(await h.db.select().from(unlList)).toHaveLength(1);
    });

    it('unl store maps divergent same-sequence publisher manifest evidence to a tagged PublisherManifestConflict result', async () => {
        const first = await store.publisherUnl.recordPublisherUnlSnapshot(unlSnapshot());
        if (Result.isError(first)) {
            throw first.error;
        }

        // Same publisher and manifest sequence, but divergent manifest bytes: appendPublisherManifests
        // runs before the list-row write, so the store facade must surface this as the tagged
        // PublisherManifestConflict (not a generic PostgresOperationFailed), which the observer maps to
        // the publisher_manifest_conflict collector event.
        const base = unlSnapshot();
        const conflict = await store.publisherUnl.recordPublisherUnlSnapshot(
            unlSnapshot({ publisherManifest: { ...base.publisherManifest, manifestHex: 'DIVERGENT' } }),
        );
        expect(Result.isError(conflict)).toBe(true);
        if (!Result.isError(conflict)) {
            throw new Error('expected a publisher manifest conflict');
        }
        expect(conflict.error).toMatchObject({ _tag: 'PublisherManifestConflict', seq: 1 });
        // The conflicting write rolled back, leaving the first snapshot's manifest bytes intact.
        const rows = await h.db.select().from(publisherManifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).manifestHex).toBe('publisher-manifest-1');
    });

    it('unl store records a NegativeUNL snapshot through the facade', async () => {
        const recorded = await store.negativeUnl.recordNegativeUnlSnapshot(negativeUnlSnapshot());

        expect(Result.isOk(recorded)).toBe(true);
        expect(await h.db.select().from(validator)).toHaveLength(1);
        const row = firstRow(await h.db.select().from(negativeUnl));
        expect(row.validatorMasterKey).toBe(capturedMasterKey);
        expect(row.disabledFromIndex).toBe(100);
    });

    it('unl store wraps unexpected NegativeUNL snapshot failures in a tagged error', async () => {
        const broken = createPostgresStore(h.connectionString);
        await broken.close();

        const recorded = await broken.negativeUnl.recordNegativeUnlSnapshot(negativeUnlSnapshot());

        expect(Result.isError(recorded)).toBe(true);
        if (!Result.isError(recorded)) {
            throw new Error('expected NegativeUNL record to fail');
        }
        expect(recorded.error).toMatchObject({
            _tag: 'PostgresOperationFailed',
            operation: 'recordNegativeUnlSnapshot',
        });
    });

    it('amendment store records a feature snapshot through the facade', async () => {
        const recorded = await store.amendments.recordFeatureSnapshot(featureSnapshot());

        expect(Result.isOk(recorded)).toBe(true);
        expect(await h.db.select().from(amendment)).toHaveLength(1);
        const row = firstRow(await h.db.select().from(amendmentStatus));
        expect(row.amendmentId).toBe(amendmentIdValue);
        expect(row.enabled).toBe(false);
    });

    it('amendment store wraps unexpected feature snapshot failures in a tagged error', async () => {
        const broken = createPostgresStore(h.connectionString);
        await broken.close();

        const recorded = await broken.amendments.recordFeatureSnapshot(featureSnapshot());

        expect(Result.isError(recorded)).toBe(true);
        if (!Result.isError(recorded)) {
            throw new Error('expected amendment feature record to fail');
        }
        expect(recorded.error).toMatchObject({
            _tag: 'PostgresOperationFailed',
            operation: 'recordFeatureSnapshot',
        });
    });

    it('rolls back validator anchors when a validation cannot be written', async () => {
        await expectRejectsWithCode(
            store.persistFactBatch({
                factType: FactType.validation,
                facts: [
                    validationFact({
                        validatorMasterKey: validatorKey(capturedMasterKey),
                        ledgerIndex: ledgerIndex(10),
                        ledgerHash: null as unknown as LedgerHash,
                        status: 'full',
                        signingTime: null,
                        arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                    }),
                ],
            }),
            '23502',
        );

        expect(await h.db.select().from(validator)).toHaveLength(0);
        expect(await h.db.select().from(validation)).toHaveLength(0);
    });

    it('crawl store writes node history and suppresses unchanged changelog rows', async () => {
        const key = nodeKeyBytes(3);
        await store.crawl.recordNodeObservations(
            [
                {
                    nodePublicKey: key,
                    observedAt: new Date('2026-03-01T00:00:01.000Z'),
                    direct: true,
                    version: '2.0.0',
                    serverState: 'full',
                    oldestLedger: 100,
                    newestLedger: 200,
                    ledgerRanges: 1,
                    ledgerCount: 101,
                },
            ],
            [],
        );
        await store.crawl.recordNodeObservations(
            [
                {
                    nodePublicKey: key,
                    observedAt: new Date('2026-03-01T00:00:02.000Z'),
                    direct: true,
                    version: '2.0.0',
                    serverState: 'full',
                    oldestLedger: 100,
                    newestLedger: 240,
                    ledgerRanges: 1,
                    ledgerCount: 141,
                },
            ],
            [],
        );

        expect(await h.db.select().from(node)).toHaveLength(1);
        expect(await h.db.select().from(nodeVersion)).toHaveLength(1);
        expect(await h.db.select().from(nodeState)).toHaveLength(1);
    });

    it('crawl store loads every anchored node public key', async () => {
        const key = nodeKeyBytes(4);
        await store.crawl.recordNodeObservations(
            [
                {
                    nodePublicKey: key,
                    observedAt: new Date('2026-03-01T00:00:01.000Z'),
                    direct: true,
                    version: '2.0.0',
                    serverState: 'full',
                    oldestLedger: 100,
                    newestLedger: 200,
                    ledgerRanges: 1,
                    ledgerCount: 101,
                },
            ],
            [],
        );

        const loaded = await store.crawl.loadNodePublicKeys();

        expect(Result.isOk(loaded)).toBe(true);
        if (Result.isError(loaded)) {
            throw new Error('expected node key load to succeed');
        }
        expect(loaded.value).toContain(nodePublicKeyToString(key));
    });

    it('crawl store wraps unexpected node-key load failures in a tagged error', async () => {
        const broken = createPostgresStore(h.connectionString);
        await broken.close();

        const loaded = await broken.crawl.loadNodePublicKeys();

        expect(Result.isError(loaded)).toBe(true);
        if (!Result.isError(loaded)) {
            throw new Error('expected node key load to fail');
        }
        expect(loaded.error).toMatchObject({ _tag: 'PostgresOperationFailed', operation: 'loadNodePublicKeys' });
    });

    it('crawl store wraps unexpected node-observation failures in a tagged error', async () => {
        const broken = createPostgresStore(h.connectionString);
        await broken.close();

        const recorded = await broken.crawl.recordNodeObservations(
            [
                {
                    nodePublicKey: nodeKeyBytes(9),
                    observedAt: new Date('2026-03-01T00:00:01.000Z'),
                    direct: true,
                    version: '2.0.0',
                    serverState: 'full',
                    oldestLedger: 100,
                    newestLedger: 200,
                    ledgerRanges: 1,
                    ledgerCount: 101,
                },
            ],
            [],
        );

        expect(Result.isError(recorded)).toBe(true);
        if (!Result.isError(recorded)) {
            throw new Error('expected record to fail');
        }
        expect(recorded.error).toMatchObject({ _tag: 'PostgresOperationFailed', operation: 'recordNodeObservations' });
    });

    it('crawl store preserves a divergent endpoint-change key as a tagged conflict and rolls back', async () => {
        const key = nodeKeyBytes(30);
        const obs = (over: { observedAt: Date }) => ({
            nodePublicKey: key,
            direct: true as const,
            version: '2.0.0',
            serverState: 'full',
            oldestLedger: 100,
            newestLedger: 200,
            ledgerRanges: 1,
            ledgerCount: 101,
            ...over,
        });
        const t1 = new Date('2026-03-01T00:00:01.000Z');
        const t2 = new Date('2026-03-01T00:00:02.000Z');

        const first = await store.crawl.recordNodeObservations(
            [obs({ observedAt: t1 })],
            [{ nodePublicKey: key, ip: '1.1.1.1', peerPort: 2459 }],
        );
        if (Result.isError(first)) throw first.error;
        // A real move to 2.2.2.2 appends the (node, t2) change row and updates the current endpoint.
        const moved = await store.crawl.recordNodeObservations(
            [obs({ observedAt: t2 })],
            [{ nodePublicKey: key, ip: '2.2.2.2', peerPort: 2459 }],
        );
        if (Result.isError(moved)) throw moved.error;

        // A different move (now to 3.3.3.3) at the SAME changed_at t2 is a genuine conflict, not a replay.
        const conflict = await store.crawl.recordNodeObservations(
            [obs({ observedAt: t2 })],
            [{ nodePublicKey: key, ip: '3.3.3.3', peerPort: 2459 }],
        );
        expect(Result.isError(conflict)).toBe(true);
        if (!Result.isError(conflict)) {
            throw new Error('expected a node endpoint change conflict');
        }
        expect(conflict.error).toMatchObject({ _tag: 'NodeEndpointChangeConflict' });

        // The conflicting write rolled back: current endpoint stays 2.2.2.2 and only the one change row exists.
        const endpointRow = firstRow(await h.db.select().from(nodeEndpoint));
        expect(endpointRow.ip).toBe('2.2.2.2');
        const changeRows = await h.db.select().from(nodeEndpointChange);
        expect(changeRows).toHaveLength(1);
        expect(firstRow(changeRows)).toMatchObject({ previousIp: '1.1.1.1', newIp: '2.2.2.2' });
    });

    it('geo store wraps unexpected applyGeoLookupResult failures in a tagged error', async () => {
        const broken = createPostgresStore(h.connectionString);
        await broken.close();

        const recorded = await broken.geo.applyGeoLookupResult({
            nodePublicKey: nodeKeyBytes(10),
            expectedIp: '1.1.1.1',
            checkedAt: new Date('2026-06-01T00:00:00.000Z'),
            reading: null,
        });

        expect(Result.isError(recorded)).toBe(true);
        if (!Result.isError(recorded)) {
            throw new Error('expected geo record to fail');
        }
        expect(recorded.error).toMatchObject({ _tag: 'PostgresOperationFailed', operation: 'applyGeoLookupResult' });
    });

    it('probe store wraps unexpected loadProbeTargets failures in a tagged error', async () => {
        const broken = createPostgresStore(h.connectionString);
        await broken.close();

        const loaded = await broken.probe.loadProbeTargets({ recencyCutoff: new Date('2026-06-01T00:00:00.000Z') });

        expect(Result.isError(loaded)).toBe(true);
        if (!Result.isError(loaded)) {
            throw new Error('expected probe load to fail');
        }
        expect(loaded.error).toMatchObject({ _tag: 'PostgresOperationFailed', operation: 'loadProbeTargets' });
    });

    it('startCrawl closes an orphaned open run as interrupted then opens a new one; endCrawl closes it by id', async () => {
        const first = await store.crawl.startCrawl({ startedAt: new Date('2026-04-01T00:00:00.000Z') });
        if (Result.isError(first)) {
            throw first.error;
        }
        const second = await store.crawl.startCrawl({ startedAt: new Date('2026-04-01T00:02:00.000Z') });
        if (Result.isError(second)) {
            throw second.error;
        }
        const closed = await store.crawl.endCrawl({
            crawlId: second.value,
            finishedAt: new Date('2026-04-01T00:03:00.000Z'),
            nodesDiscovered: 5,
            result: 'success',
        });
        expect(Result.isOk(closed)).toBe(true);

        const rows = await h.db.select().from(crawlRun).orderBy(crawlRun.startedAt);
        expect(rows).toHaveLength(2);
        expect(rows[0]?.result).toBe('interrupted');
        expect(rows[1]?.result).toBe('success');
        expect(rows[1]?.nodesDiscovered).toBe(5);
    });

    it('endCrawl returns a tagged error when the crawl id is no longer open', async () => {
        const started = await store.crawl.startCrawl({ startedAt: new Date('2026-04-01T00:00:00.000Z') });
        if (Result.isError(started)) {
            throw started.error;
        }
        const closed = await store.crawl.endCrawl({
            crawlId: started.value,
            finishedAt: new Date('2026-04-01T00:03:00.000Z'),
            nodesDiscovered: 5,
            result: 'success',
        });
        expect(Result.isOk(closed)).toBe(true);

        const duplicateClose = await store.crawl.endCrawl({
            crawlId: started.value,
            finishedAt: new Date('2026-04-01T00:04:00.000Z'),
            nodesDiscovered: 5,
            result: 'success',
        });
        expect(Result.isError(duplicateClose)).toBe(true);
        if (!Result.isError(duplicateClose)) {
            throw new Error('expected duplicate close to fail');
        }
        expect(duplicateClose.error).toMatchObject({ _tag: 'CrawlRunNotOpen' });
    });

    it('stream store opens and closes sessions, wrapping results', async () => {
        const key = nodeKeyBytes(4);

        const opened = await store.streams.openConnectionSession({
            nodePublicKey: key,
            endpointUrl: 'wss://198.51.100.7:51233',
            openedAt: new Date('2026-04-01T00:00:00.000Z'),
        });
        if (Result.isError(opened)) {
            throw opened.error;
        }
        expect(opened.value.supersededSessionId).toBeNull();

        const closed = await store.streams.closeConnectionSession({
            sessionId: opened.value.sessionId,
            closedAt: new Date('2026-04-01T00:01:00.000Z'),
            reason: 'close',
            closeCode: 1006,
        });
        expect(Result.isOk(closed)).toBe(true);

        const row = firstRow(await h.db.select().from(nodeConnectionSession));
        expect(row.closeReason).toBe('close');
        expect(row.closeCode).toBe(1006);
    });

    it('stream store open supersedes a stale open row and surfaces the superseded id', async () => {
        const key = nodeKeyBytes(5);
        const first = await store.streams.openConnectionSession({
            nodePublicKey: key,
            endpointUrl: 'wss://198.51.100.7:51233',
            openedAt: new Date('2026-04-01T00:00:00.000Z'),
        });
        if (Result.isError(first)) {
            throw first.error;
        }

        const second = await store.streams.openConnectionSession({
            nodePublicKey: key,
            endpointUrl: 'wss://198.51.100.8:443',
            openedAt: new Date('2026-04-01T00:02:00.000Z'),
        });
        if (Result.isError(second)) {
            throw second.error;
        }

        expect(second.value.supersededSessionId).toBe(first.value.sessionId);
    });

    it('stream store wraps unexpected persistence failures in a tagged error', async () => {
        const key = nodeKeyBytes(6);

        const opened = await store.streams.openConnectionSession({
            nodePublicKey: key,
            endpointUrl: null as unknown as string,
            openedAt: new Date('2026-04-01T00:00:00.000Z'),
        });

        expect(Result.isError(opened)).toBe(true);
        if (!Result.isError(opened)) {
            throw new Error('expected open to fail');
        }
        expect(opened.error).toMatchObject({ _tag: 'PostgresOperationFailed', operation: 'openConnectionSession' });
        // The anchor insert rolled back with the failed session insert.
        expect(await h.db.select().from(node)).toHaveLength(0);
    });

    it('stream store bulk-closes every open session for restart and shutdown cleanup', async () => {
        const keyA = nodeKeyBytes(7);
        const keyB = nodeKeyBytes(8);
        for (const key of [keyA, keyB]) {
            const opened = await store.streams.openConnectionSession({
                nodePublicKey: key,
                endpointUrl: 'wss://198.51.100.7:51233',
                openedAt: new Date('2026-04-01T00:00:00.000Z'),
            });
            if (Result.isError(opened)) {
                throw opened.error;
            }
        }

        const closed = await store.streams.closeOpenConnectionSessions({
            closedAt: new Date('2026-04-01T00:05:00.000Z'),
            reason: 'observer_shutdown',
        });
        expect(Result.isOk(closed)).toBe(true);

        const rows = await h.db.select().from(nodeConnectionSession);
        expect(rows).toHaveLength(2);
        expect(rows.every((r) => r.closeReason === 'observer_shutdown')).toBe(true);
    });

    it('stream store closes the row it opened when the attempt already aborted, in one workflow', async () => {
        const key = nodeKeyBytes(24);
        const aborted = new AbortController();
        aborted.abort();

        const opened = await store.streams.openConnectionSession(
            {
                nodePublicKey: key,
                endpointUrl: 'wss://198.51.100.7:51233',
                openedAt: new Date('2026-04-01T00:00:00.000Z'),
            },
            { signal: aborted.signal },
        );
        if (Result.isError(opened)) {
            throw opened.error;
        }

        // The store observed the abort and compensated inline: the row exists but is already closed, so
        // no detached close is left to race pool shutdown.
        expect(opened.value.closedOnAbort).toBe(true);
        const row = firstRow(await h.db.select().from(nodeConnectionSession));
        expect(row.closeReason).toBe('close');
        expect(row.closeCode).toBeNull();
        expect(row.closedAt).not.toBeNull();
    });

    it('stream store refuses a session open once its pool has been closed', async () => {
        const broken = createPostgresStore(h.connectionString);
        await broken.close();

        const opened = await broken.streams.openConnectionSession({
            nodePublicKey: nodeKeyBytes(25),
            endpointUrl: 'wss://198.51.100.7:51233',
            openedAt: new Date('2026-04-01T00:00:00.000Z'),
        });

        expect(Result.isError(opened)).toBe(true);
        if (!Result.isError(opened)) {
            throw new Error('expected open to be refused');
        }
        expect(opened.error).toMatchObject({ _tag: 'PostgresOperationFailed', operation: 'openConnectionSession' });
    });

    it('stream store wraps unexpected bulk-close failures in a tagged error', async () => {
        const broken = createPostgresStore(h.connectionString);
        await broken.close();

        const closed = await broken.streams.closeOpenConnectionSessions({
            closedAt: new Date('2026-04-01T00:05:00.000Z'),
            reason: 'observer_shutdown',
        });

        expect(Result.isError(closed)).toBe(true);
        if (!Result.isError(closed)) {
            throw new Error('expected bulk close to fail');
        }
        expect(closed.error).toMatchObject({
            _tag: 'PostgresOperationFailed',
            operation: 'closeOpenConnectionSessions',
        });
    });

    it('compaction store wraps unexpected validation-compaction failures in a tagged error', async () => {
        const broken = createPostgresStore(h.connectionString);
        await broken.close();

        const result = await broken.compaction.runValidationCompaction({
            hotWindowLedgers: 512,
            configuredPublisherMasterKeys: [publisherKey(publisherIdValue)],
        });

        expect(Result.isError(result)).toBe(true);
        if (!Result.isError(result)) {
            throw new Error('expected compaction to fail');
        }
        expect(result.error).toMatchObject({
            _tag: 'PostgresOperationFailed',
            operation: 'runValidationCompaction',
        });
    });

    it('retention store wraps a successful prune pass in a Result.ok of per-table outcomes', async () => {
        const result = await store.retention.pruneExpired({
            retention: 90,
            nodePeerListing: 90,
            hourly: 90,
            daily: 90,
        });

        expect(Result.isOk(result)).toBe(true);
        if (Result.isError(result)) {
            throw result.error;
        }
        // Nothing to prune on the freshly truncated store, so every table reports zero deletions, and the
        // registry covers the operational tables that previously grew unbounded. node_coverage is current
        // state (not history) and no longer in the retention registry.
        expect(result.value.every((outcome) => outcome.deleted === 0)).toBe(true);
        expect(result.value.map((outcome) => outcome.label)).toEqual(
            expect.arrayContaining(['ledger_branch', 'crawl_run', 'node_connection_session']),
        );
        expect(result.value.map((outcome) => outcome.label)).not.toContain('node_coverage');
    });
});
