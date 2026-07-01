import { describe, it, expect } from '@jest/globals';
import { isCrawlIncompleteResult, parseLedgerHash, parseLedgerIndex, Result } from '@vhs-plus/domain';
import { makeBackpressureEvent, makeCrawlIncompleteEvent, type FactForTable, type FactShape } from '../src/index.ts';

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

describe('fact', () => {
    it('fact envelope is constructible and carries its fields', () => {
        const shape: FactShape = 'sample';
        const fact: FactForTable<'validation'> = {
            table: 'validation',
            shape,
            observedAt: new Date('2026-06-25T00:00:00.000Z'),
            payload: {
                validatorMasterKey: 'V1',
                ledgerIndex: ledgerIndex(42),
                ledgerHash: ledgerHash(canonicalLedgerHash),
                status: 'full',
                arrivalTime: new Date('2026-06-25T00:00:01.000Z'),
            },
        };

        expect(fact.table).toBe('validation');
        expect(fact.shape).toBe('sample');
        expect(fact.observedAt.toISOString()).toBe('2026-06-25T00:00:00.000Z');
        expect(fact.payload.ledgerIndex).toBe(42);
    });

    it('changelog shape is a valid envelope shape', () => {
        const fact: FactForTable<'collector_event'> = {
            table: 'collector_event',
            shape: 'changelog',
            observedAt: new Date(),
            payload: {
                observedAt: new Date('2026-06-25T00:00:00.000Z'),
                kind: 'writer_backpressure',
            },
        };

        expect(fact.shape).toBe('changelog');
    });

    it('builds groupable writer backpressure events with a numeric count', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');

        const fact = makeBackpressureEvent({ observedAt, dropped: 7 });

        expect(fact.table).toBe('collector_event');
        expect(fact.shape).toBe('sample');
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
        expect(fact.shape).toBe('sample');
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'crawl_incomplete',
            subject: 'crawl',
            reason: 'timeout',
            count: 3,
        });
    });
});
