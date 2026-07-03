import { it, expect, beforeAll, afterAll, afterEach } from '@jest/globals';
import {
    parseLedgerHash,
    parseLedgerIndex,
    parseAmendmentId,
    parseManifestSequence,
    parseNodePublicKey,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    parseXrplServerVersion,
    Result,
} from '@vhs-plus/domain';
import type { FactForTable } from '@vhs-plus/facts';
import { createPostgresStore, type ObserverStore } from '../src/index.ts';
import { describeDb, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';
import {
    amendmentVote,
    collectorEvent,
    ledger,
    manifest,
    node,
    nodeState,
    nodeVersion,
    observerStatus,
    validation,
    validator,
    validatorStatus,
} from '../src/schema/index.ts';

const observedAt = new Date('2026-06-26T00:00:00.000Z');
const canonicalLedgerHash = 'A'.repeat(64);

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

const ledgerFact = (): FactForTable<'ledger'> => ({
    table: 'ledger',
    observedAt,
    payload: {
        ledgerIndex: ledgerIndex(10),
        ledgerHash: ledgerHash(canonicalLedgerHash),
        closeTime: observedAt,
        txnCount: 3,
    },
});

const validationFact = (): FactForTable<'validation'> => ({
    table: 'validation',
    observedAt,
    payload: {
        validatorMasterKey: validatorKey(),
        ledgerIndex: ledgerIndex(10),
        ledgerHash: ledgerHash(canonicalLedgerHash),
        status: 'full',
        arrivalTime: observedAt,
    },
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
    return result.value;
};

const manifestFact = (): FactForTable<'manifest'> => ({
    table: 'manifest',
    observedAt,
    payload: {
        masterKey: validatorKey(),
        seq: manifestSeq(4),
        observedAt,
        signingKey: signingKey(),
        domain: null,
        revoked: false,
    },
});

const observerStatusFact = (): FactForTable<'observer_status'> => ({
    table: 'observer_status',
    observedAt,
    payload: {
        observedAt,
        connectedNodes: 5,
        ledgerStreamLastMsg: observedAt,
        validationsStreamLastMsg: null,
        manifestsStreamLastMsg: null,
        version: '1.0.0',
    },
});

// base64 peer-listing form of 33 bytes -> normalized to canonical base58 by the parser.
const nodeKey = () => {
    const result = parseNodePublicKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
};

const nodeVersionFact = (): FactForTable<'node_version'> => ({
    table: 'node_version',
    observedAt,
    payload: { nodePublicKey: nodeKey(), observedAt, version: '2.0.0' },
});

const nodeStateFact = (): FactForTable<'node_state'> => ({
    table: 'node_state',
    observedAt,
    payload: { nodePublicKey: nodeKey(), observedAt, serverState: 'full' },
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

const validatorStatusFact = (): FactForTable<'validator_status'> => ({
    table: 'validator_status',
    observedAt,
    payload: {
        validatorMasterKey: validatorKey(),
        changedAt: observedAt,
        version: serverVersion('1745990418282389504'),
        flagLedgerIndex: ledgerIndex(256),
    },
});

const amendmentVoteFact = (): FactForTable<'amendment_vote'> => ({
    table: 'amendment_vote',
    observedAt,
    payload: {
        validatorMasterKey: validatorKey(),
        flagLedgerIndex: ledgerIndex(256),
        changedAt: observedAt,
        amendmentIds: [amendmentId('0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')],
    },
});

const collectorEventFact = (): FactForTable<'collector_event'> => ({
    table: 'collector_event',
    observedAt,
    payload: {
        observedAt,
        kind: 'writer_backpressure',
        subject: 'sample',
        reason: 'buffer_over_capacity',
        count: 2,
    },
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
    });

    afterAll(async () => {
        try {
            await store?.close();
        } finally {
            await h?.stop();
        }
    });

    it('routes ledger facts to the ledger write path', async () => {
        await persistFactBatch({ table: 'ledger', facts: [ledgerFact()] });

        expect(await h.db.select().from(ledger)).toHaveLength(1);
    });

    it('routes validation facts, keeping the earliest validator anchor', async () => {
        await persistFactBatch({ table: 'validation', facts: [validationFact()] });

        expect(await h.db.select().from(validator)).toHaveLength(1);
        expect(await h.db.select().from(validation)).toHaveLength(1);
    });

    it('routes node_version facts to the version write path, creating the anchor', async () => {
        await persistFactBatch({ table: 'node_version', facts: [nodeVersionFact()] });

        expect(await h.db.select().from(node)).toHaveLength(1);
        const rows = await h.db.select().from(nodeVersion);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).version).toBe('2.0.0');
    });

    it('routes node_state facts to the state write path, creating the anchor', async () => {
        await persistFactBatch({ table: 'node_state', facts: [nodeStateFact()] });

        expect(await h.db.select().from(node)).toHaveLength(1);
        const rows = await h.db.select().from(nodeState);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).serverState).toBe('full');
    });

    it('routes collector_event facts (the writer backpressure path) to the event log', async () => {
        await persistFactBatch({ table: 'collector_event', facts: [collectorEventFact()] });

        const rows = await h.db.select().from(collectorEvent);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).kind).toBe('writer_backpressure');
        expect(firstRow(rows).reason).toBe('buffer_over_capacity');
        expect(firstRow(rows).count).toBe(2);
    });

    it('routes manifest facts to the manifest write path, creating the validator anchor', async () => {
        await persistFactBatch({ table: 'manifest', facts: [manifestFact()] });

        expect(await h.db.select().from(validator)).toHaveLength(1);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).seq).toBe(4);
    });

    it('routes validator_status facts to the validator status write path', async () => {
        await persistFactBatch({ table: 'validator_status', facts: [validatorStatusFact()] });

        expect(await h.db.select().from(validator)).toHaveLength(1);
        const rows = await h.db.select().from(validatorStatus);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).flagLedgerIndex).toBe(256);
    });

    it('routes amendment_vote facts to the amendment vote write path', async () => {
        await persistFactBatch({ table: 'amendment_vote', facts: [amendmentVoteFact()] });

        expect(await h.db.select().from(validator)).toHaveLength(1);
        const rows = await h.db.select().from(amendmentVote);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).vote).toBe(true);
    });

    it('routes observer_status facts to the heartbeat write path', async () => {
        await persistFactBatch({ table: 'observer_status', facts: [observerStatusFact()] });

        const rows = await h.db.select().from(observerStatus);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).connectedNodes).toBe(5);
    });
});
