import { describe, it, expect } from '@jest/globals';
import {
    isCrawlIncompleteResult,
    parseLedgerHash,
    parseLedgerIndex,
    parseNodePublicKey,
    parseValidatorPublicKey,
    Result,
} from '@vhs-plus/domain';
import {
    makeBackpressureEvent,
    makeCrawlIncompleteEvent,
    makeStreamConnectFailedEvent,
    makeStreamMessageRejectedEvent,
    shapeByTable,
    type FactForTable,
} from '../src/index.ts';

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

function validatorKey(value: string) {
    const result = parseValidatorPublicKey(value);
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

// Captured from the public validations stream of a real node.
const capturedMasterKey = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';

describe('fact', () => {
    it('fact envelope is constructible and carries its fields', () => {
        const fact: FactForTable<'validation'> = {
            table: 'validation',
            observedAt: new Date('2026-06-25T00:00:00.000Z'),
            payload: {
                validatorMasterKey: validatorKey(capturedMasterKey),
                ledgerIndex: ledgerIndex(42),
                ledgerHash: ledgerHash(canonicalLedgerHash),
                status: 'full',
                arrivalTime: new Date('2026-06-25T00:00:01.000Z'),
            },
        };

        expect(fact.table).toBe('validation');
        expect(shapeByTable[fact.table]).toBe('sample');
        expect(fact.observedAt.toISOString()).toBe('2026-06-25T00:00:00.000Z');
        expect(fact.payload.ledgerIndex).toBe(42);
    });

    it('derives the one retention shape of every table from shapeByTable', () => {
        expect(shapeByTable).toEqual({
            ledger: 'sample',
            validation: 'sample',
            node_version: 'changelog',
            node_state: 'changelog',
            manifest: 'changelog',
            observer_status: 'sample',
            collector_event: 'sample',
        });
    });

    it('builds groupable writer backpressure events with a numeric count', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');

        const fact = makeBackpressureEvent({ observedAt, dropped: 7 });

        expect(fact.table).toBe('collector_event');
        expect(shapeByTable[fact.table]).toBe('sample');
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'writer_backpressure',
            subject: 'sample',
            reason: 'buffer_over_capacity',
            count: 7,
        });
    });

    it('builds crawl incomplete events only for incomplete crawl results', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const result = 'timeout';

        if (!isCrawlIncompleteResult(result)) {
            throw new Error('expected timeout to be incomplete');
        }

        const fact = makeCrawlIncompleteEvent({ observedAt, reason: result, failedFetches: 3 });

        expect(isCrawlIncompleteResult('success')).toBe(false);
        expect(fact.table).toBe('collector_event');
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'crawl_incomplete',
            subject: 'crawl',
            reason: 'timeout',
            count: 3,
        });
    });

    it('manifest facts are changelog-shaped envelopes narrowed by their table', () => {
        const fact: FactForTable<'manifest'> = {
            table: 'manifest',
            observedAt: new Date('2026-06-25T00:00:00.000Z'),
            payload: {
                masterKey: validatorKey(capturedMasterKey),
                seq: 4,
                observedAt: new Date('2026-06-25T00:00:00.000Z'),
                signingKey: null,
                domain: 'example.com',
                revoked: false,
            },
        };

        expect(fact.table).toBe('manifest');
        expect(shapeByTable[fact.table]).toBe('changelog');
        expect(fact.payload.seq).toBe(4);
    });

    it('observer status facts are sample-shaped envelopes narrowed by their table', () => {
        const observedAt = new Date('2026-06-25T00:00:00.000Z');
        const fact: FactForTable<'observer_status'> = {
            table: 'observer_status',
            observedAt,
            payload: {
                observedAt,
                connectedNodes: 0,
                ledgerStreamLastMsg: null,
                validationsStreamLastMsg: null,
                manifestsStreamLastMsg: null,
                version: '0.0.0',
            },
        };

        expect(fact.table).toBe('observer_status');
        expect(fact.payload.connectedNodes).toBe(0);
    });

    it('builds aggregate stream connect failure events keyed by node public key', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));

        const fact = makeStreamConnectFailedEvent({
            observedAt,
            nodePublicKey: key,
            reason: 'all_endpoints_failed',
            attemptedUrls: 12,
        });

        expect(fact.table).toBe('collector_event');
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'stream_connect_failed',
            subject: key,
            reason: 'all_endpoints_failed',
            count: 12,
        });
    });

    it('builds stream message rejection events with a stable unknown subject fallback', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');

        const fact = makeStreamMessageRejectedEvent({ observedAt, streamType: null, reason: 'invalid_json_shape' });

        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'stream_message_rejected',
            subject: 'unknown',
            reason: 'invalid_json_shape',
        });
    });
});
