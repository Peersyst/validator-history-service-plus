import { it, expect, beforeAll, afterAll, afterEach } from '@jest/globals';
import {
    classifyManifestSequence,
    nodePublicKeyToString,
    parseLedgerHash,
    parseLedgerIndex,
    parseAmendmentId,
    parseManifestSequence,
    parseNodePublicKey,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    parseXrplServerVersion,
    Result,
    type NodePublicKey,
} from '@vhs-plus/domain';
import { FactType, queuedFact } from '@vhs-plus/facts';
import { sql } from 'drizzle-orm';
import { createPostgresStore, MAX_FACT_ROWS_PER_INSERT, type ObserverStore } from '../src/index.ts';
import {
    describeDb,
    dropAllValidationPartitions,
    dropAllProbePartitions,
    ensureValidationPartition,
    firstRow,
    startTestDb,
    truncateAll,
    type TestDb,
} from './support/pg.ts';
import {
    amendmentVote,
    amendmentVoteEntry,
    collectorEvent,
    ledger,
    ledgerBranch,
    manifest,
    manifestFirstRelay,
    node,
    nodeProbe,
    observerStatus,
    streamNetworkMismatch,
    validation,
    validationRetentionState,
    validator,
    validatorStatus,
} from '../src/schema/index.ts';

const observedAt = new Date('2026-06-26T00:00:00.000Z');
const canonicalLedgerHash = 'A'.repeat(64);

it('derives the insert ceiling from the widest queued fact schema', () => {
    // stream_network_mismatch has eight physical columns including its generated id.
    expect(MAX_FACT_ROWS_PER_INSERT).toBe(8_191);
});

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

// Captured from the public validations stream of a real node.
const validatorKey = (value = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf') => {
    const result = parseValidatorMasterPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
};

const ledgerFact = () =>
    queuedFact.ledgerBranch({
        ledgerIndex: ledgerIndex(10),
        ledgerHash: ledgerHash(canonicalLedgerHash),
        closeTime: observedAt,
        txnCount: 3,
        firstCorroboratedAt: new Date('2026-06-26T00:00:02.000Z'),
    });

const validationFact = (index = 10) =>
    queuedFact.validation({
        validatorMasterKey: validatorKey(),
        ledgerIndex: ledgerIndex(index),
        ledgerHash: ledgerHash(canonicalLedgerHash),
        status: 'full',
        signingTime: null,
        arrivalTime: observedAt,
    });

const signingKey = (value = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc') => {
    const result = parseValidatorSigningPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
};

const manifestSeq = (value: number) => {
    const result = parseManifestSequence(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    const classified = classifyManifestSequence(result.value);
    if (classified.revoked) {
        throw new Error('manifest fact fixture must use an active sequence');
    }
    return classified.seq;
};

const manifestFact = () =>
    queuedFact.manifest({
        manifest: {
            evidence: 'claim',
            masterKey: validatorKey(),
            seq: manifestSeq(4),
            observedAt,
            signingKey: signingKey(),
            domain: null,
            revoked: false,
        },
        reportingNodePublicKey: probeKey(),
    });

const observerStatusFact = () =>
    queuedFact.observerStatus({
        observedAt,
        connectedNodes: 5,
        ledgerStreamLastMsg: observedAt,
        validationsStreamLastMsg: null,
        manifestsStreamLastMsg: null,
        version: '1.0.0',
    });

const serverVersion = (value: string) => {
    const result = parseXrplServerVersion(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
};

const amendmentId = (value: string) => {
    const result = parseAmendmentId(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
};

const validatorStatusFact = () =>
    queuedFact.validatorStatus({
        validatorMasterKey: validatorKey(),
        changedAt: observedAt,
        version: serverVersion('1745990418282389504'),
        flagLedgerIndex: ledgerIndex(256),
    });

const amendmentVoteFact = () =>
    queuedFact.amendmentVote({
        validatorMasterKey: validatorKey(),
        flagLedgerIndex: ledgerIndex(256),
        changedAt: observedAt,
        amendmentIds: [amendmentId('0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')],
    });

const unlProbeResultFact = () =>
    queuedFact.unlProbeResult({
        observedAt,
        kind: 'unl_probe_result',
        subject: 'https://publisher.example/',
        ledgerIndex: null,
        reason: 'tls',
        count: null,
    });

const collectorEventFact = () =>
    queuedFact.collectorEvent({
        observedAt,
        kind: 'writer_backpressure',
        subject: 'sample',
        reason: 'buffer_over_capacity',
        count: 2,
    });

function probeKey(): NodePublicKey {
    const bytes = new Uint8Array(33).fill(0x44);
    bytes[0] = 0x02;
    const parsed = parseNodePublicKey(Buffer.from(bytes).toString('base64'));
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

// The default store uses the real clock and a 1h probe hot window, so the probe observation must be
// recent to clear the raw-retention admission guard: a fresh probe carries the current instant.
const probeFact = () =>
    queuedFact.nodeProbe({
        nodePublicKey: probeKey(),
        observedAt: new Date(),
        rttMs: 42,
        result: 'success',
    });

const networkMismatchFact = () =>
    queuedFact.streamNetworkMismatch({
        nodePublicKey: probeKey(),
        endpointUrl: 'ws://203.0.113.7:6006',
        expectedNetworkId: 0,
        actualNetworkId: 1,
        observedAt,
        recentUntil: new Date(observedAt.getTime() + 3_660_000),
    });

describeDb('persist fact batch', () => {
    let h: TestDb;
    let store: ObserverStore;
    let persistFactBatch: ObserverStore['persistFactBatch'];

    beforeAll(async () => {
        h = await startTestDb();
        store = createPostgresStore(h.connectionString);
        persistFactBatch = store.persistFactBatch;
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
        await dropAllValidationPartitions(h.db);
        await dropAllProbePartitions(h.db);
    });

    afterAll(async () => {
        try {
            await store?.close();
        } finally {
            await h?.stop();
        }
    });

    it('routes stream network mismatches to the bounded episode workflow', async () => {
        await h.db.insert(node).values({ publicKey: probeKey(), firstSeen: observedAt });
        await persistFactBatch({
            factType: FactType.streamNetworkMismatch,
            facts: [networkMismatchFact(), networkMismatchFact()],
        });

        expect(await h.db.select().from(streamNetworkMismatch)).toHaveLength(1);
    });

    it('routes corroborated ledger branch facts to the branch write path', async () => {
        await persistFactBatch({ factType: FactType.ledgerBranch, facts: [ledgerFact()] });

        expect(await h.db.select().from(ledger)).toHaveLength(1);
        expect(await h.db.select().from(ledgerBranch)).toHaveLength(1);
    });

    it('routes validation facts, keeping the earliest validator anchor', async () => {
        await persistFactBatch({ factType: FactType.validation, facts: [validationFact()] });
        await persistFactBatch({ factType: FactType.validation, facts: [validationFact()] });

        expect(await h.db.select().from(validator)).toHaveLength(1);
        expect(await h.db.select().from(validation)).toHaveLength(1);
    });

    it('rejects below the classified floor without writing anchors or an attached raw partition', async () => {
        const admissionTime = new Date('2026-06-27T00:00:00.000Z');
        await ensureValidationPartition(h.db, 10);
        await h.db.insert(validationRetentionState).values({
            rawFloorLedgerIndex: 0,
            classifiedFloorLedgerIndex: 512,
        });
        const scoped = createPostgresStore(h.connectionString, { now: () => admissionTime });

        try {
            await scoped.persistFactBatch({
                factType: FactType.validation,
                facts: [validationFact(10), validationFact(11)],
            });
            expect(await h.db.select().from(validator)).toHaveLength(0);
            expect(await h.db.select().from(validation)).toHaveLength(0);

            await scoped.persistFactBatch({
                factType: FactType.validation,
                facts: [validationFact(512)],
            });
        } finally {
            await scoped.close();
        }

        expect(await h.db.select().from(validator)).toHaveLength(1);
        expect(await h.db.select().from(validation)).toEqual([expect.objectContaining({ ledgerIndex: 512 })]);
        const partitions = await h.db.execute(sql`
            select
                to_regclass('public.validation_p0') is not null as classified_partition,
                to_regclass('public.validation_p512') is not null as admitted_partition
        `);
        expect(partitions.rows).toEqual([
            expect.objectContaining({ classified_partition: true, admitted_partition: true }),
        ]);
        expect(await h.db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: 512 }),
        ]);
        expect(await h.db.select().from(collectorEvent)).toEqual([
            expect.objectContaining({
                observedAt: admissionTime,
                kind: 'validation_rejected',
                subject: null,
                ledgerIndex: 11,
                reason: 'below_raw_floor',
                count: 2,
            }),
        ]);
    });

    it('routes collector_event facts (the writer backpressure path) to the event log', async () => {
        await persistFactBatch({ factType: FactType.collectorEvent, facts: [collectorEventFact()] });

        const rows = await h.db.select().from(collectorEvent);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).kind).toBe('writer_backpressure');
        expect(firstRow(rows).reason).toBe('buffer_over_capacity');
        expect(firstRow(rows).count).toBe(2);
    });

    it('routes dedicated UNL probe results to the collector event log without changing their payload', async () => {
        await persistFactBatch({ factType: FactType.unlProbeResult, facts: [unlProbeResultFact()] });

        expect(await h.db.select().from(collectorEvent)).toEqual([
            expect.objectContaining({
                observedAt,
                kind: 'unl_probe_result',
                subject: 'https://publisher.example/',
                ledgerIndex: null,
                reason: 'tls',
                count: null,
            }),
        ]);
    });

    it('routes manifest facts to canonical history and observer-relative first-relay evidence', async () => {
        await persistFactBatch({ factType: FactType.manifest, facts: [manifestFact()] });

        expect(await h.db.select().from(validator)).toHaveLength(1);
        expect(await h.db.select().from(node)).toHaveLength(1);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).seq).toBe(4);
        expect(await h.db.select().from(manifestFirstRelay)).toEqual([
            expect.objectContaining({
                masterKey: validatorKey(),
                seq: 4,
                reportingNodePublicKey: probeKey(),
                firstObservedAt: observedAt,
            }),
        ]);
    });

    it('routes validator_status facts to the validator status write path', async () => {
        await persistFactBatch({ factType: FactType.validatorStatus, facts: [validatorStatusFact()] });

        expect(await h.db.select().from(validator)).toHaveLength(1);
        const rows = await h.db.select().from(validatorStatus);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).flagLedgerIndex).toBe(256);
    });

    it('routes amendment_vote facts to the header-plus-entry write path', async () => {
        await persistFactBatch({ factType: FactType.amendmentVote, facts: [amendmentVoteFact()] });

        expect(await h.db.select().from(validator)).toHaveLength(1);
        const headers = await h.db.select().from(amendmentVote);
        expect(headers).toHaveLength(1);
        expect(firstRow(headers).flagLedgerIndex).toBe(256);
        const entries = await h.db.select().from(amendmentVoteEntry);
        expect(entries).toHaveLength(1);
        expect(firstRow(entries).amendmentId).toBe('0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF');
    });

    it('routes observer_status facts to the heartbeat write path', async () => {
        await persistFactBatch({ factType: FactType.observerStatus, facts: [observerStatusFact()] });

        const rows = await h.db.select().from(observerStatus);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).connectedNodes).toBe(5);
    });

    it('routes node_probe facts to the probe write path, creating the node anchor', async () => {
        const fact = probeFact();
        await persistFactBatch({ factType: FactType.nodeProbe, facts: [fact] });

        expect(await h.db.select().from(node)).toHaveLength(1);
        const rows = await h.db.select().from(nodeProbe);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows)).toMatchObject({
            nodePublicKey: nodePublicKeyToString(fact.payload.nodePublicKey),
            result: 'success',
        });
    });

    it('no-ops on an empty node_probe batch (no rows, no partitions)', async () => {
        await persistFactBatch({ factType: FactType.nodeProbe, facts: [] });
        expect(await h.db.select().from(nodeProbe)).toHaveLength(0);
    });
});
