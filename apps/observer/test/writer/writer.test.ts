import { describe, it, expect, jest } from '@jest/globals';
import { parseLedgerHash, parseLedgerIndex, type Fact, type FactBatch, type FactForTable } from '@vhs-plus/domain';
import pino from 'pino';
import { Writer, type FactSink } from '../../src/writer/writer.ts';

const silentLogger = (): pino.Logger => pino({ level: 'silent' });

const flush = (): Promise<void> => new Promise<void>((resolve) => setImmediate(resolve));

const fixedClock = (): (() => Date) => () => new Date('2026-06-26T00:00:00.000Z');
const observedAt = new Date('2026-06-26T00:00:00.000Z');

function ledgerIndex(value: number) {
    return parseLedgerIndex(value);
}

function ledgerHash(id: number) {
    return parseLedgerHash(id.toString(16).toUpperCase().padStart(64, '0'));
}

type RecordedCall = {
    readonly [Table in Fact['table']]: { readonly table: Table; readonly facts: FactForTable<Table>[] };
}[Fact['table']];

type RecordedCallFor<Table extends Fact['table']> = Extract<RecordedCall, { readonly table: Table }>;

function recordBatch(calls: RecordedCall[], batch: FactBatch): void {
    switch (batch.table) {
        case 'ledger':
            calls.push({ table: batch.table, facts: [...batch.facts] });
            break;
        case 'validation':
            calls.push({ table: batch.table, facts: [...batch.facts] });
            break;
        case 'collector_event':
            calls.push({ table: batch.table, facts: [...batch.facts] });
            break;
    }
}

function findCall<Table extends Fact['table']>(
    calls: readonly RecordedCall[],
    table: Table,
): RecordedCallFor<Table> | undefined {
    return calls.find((call): call is RecordedCallFor<Table> => call.table === table);
}

// Records every (table, facts) the writer hands to the sink, optionally failing one table.
function recordingSink(failTable?: Fact['table']): { sink: FactSink; calls: RecordedCall[] } {
    const calls: RecordedCall[] = [];
    const sink: FactSink = async (batch) => {
        recordBatch(calls, batch);
        if (batch.table === failTable) {
            throw new Error(`sink failed for ${batch.table}`);
        }
    };
    return { sink, calls };
}

const ledgerFact = (id: number, shape: Fact['shape'] = 'sample'): FactForTable<'ledger'> => ({
    table: 'ledger',
    shape,
    observedAt,
    payload: {
        ledgerIndex: ledgerIndex(id),
        closeTime: observedAt,
        ledgerHash: ledgerHash(id),
        txnCount: id,
    },
});

const validationFact = (id: number, shape: Fact['shape'] = 'sample'): FactForTable<'validation'> => ({
    table: 'validation',
    shape,
    observedAt,
    payload: {
        validatorMasterKey: `V${id}`,
        ledgerIndex: ledgerIndex(id),
        ledgerHash: ledgerHash(id),
        status: 'full',
        arrivalTime: observedAt,
    },
});

describe('writer', () => {
    it('flushes facts grouped by their target table', async () => {
        const { sink, calls } = recordingSink();
        const writer = new Writer({ sink, logger: silentLogger(), maxBufferedFacts: 100, batchSize: 100, flushIntervalMs: 1000 });

        writer.enqueue(validationFact(1));
        writer.enqueue(ledgerFact(2));
        writer.enqueue(validationFact(3));
        await writer.flush();

        const validations = findCall(calls, 'validation');
        const ledgers = findCall(calls, 'ledger');
        expect(calls).toHaveLength(2);
        expect(validations?.facts.map((f) => f.payload.ledgerIndex)).toEqual([1, 3]);
        expect(ledgers?.facts.map((f) => f.payload.ledgerIndex)).toEqual([2]);
    });

    it('does nothing when the queue is empty', async () => {
        const { sink, calls } = recordingSink();
        const writer = new Writer({ sink, logger: silentLogger(), maxBufferedFacts: 100, batchSize: 100, flushIntervalMs: 1000 });

        await writer.flush();

        expect(calls).toHaveLength(0);
    });

    it('flushes automatically once the batch size is reached', async () => {
        const { sink, calls } = recordingSink();
        const writer = new Writer({ sink, logger: silentLogger(), maxBufferedFacts: 100, batchSize: 2, flushIntervalMs: 1000 });

        writer.enqueue(validationFact(1));
        expect(calls).toHaveLength(0);
        writer.enqueue(validationFact(2));
        await flush();

        expect(calls).toHaveLength(1);
        expect(calls[0].facts).toHaveLength(2);
    });

    it('flushes on the time interval', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const { sink, calls } = recordingSink();
            const writer = new Writer({ sink, logger: silentLogger(), maxBufferedFacts: 100, batchSize: 100, flushIntervalMs: 100 });
            await writer.start();

            writer.enqueue(ledgerFact(1));
            jest.advanceTimersByTime(100);
            await flush();

            expect(calls).toHaveLength(1);
            await writer.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('drops the oldest sample facts beyond capacity, keeping changelog facts', async () => {
        const { sink, calls } = recordingSink();
        const writer = new Writer({ sink, logger: silentLogger(), maxBufferedFacts: 3, batchSize: 100, flushIntervalMs: 1000, now: fixedClock() });

        writer.enqueue(validationFact(1)); // oldest sample, dropped
        writer.enqueue(validationFact(2, 'changelog')); // never dropped
        writer.enqueue(validationFact(3)); // dropped
        writer.enqueue(validationFact(4));
        writer.enqueue(validationFact(5)); // pushes length to 5 over capacity 3
        await writer.flush();

        const validations = findCall(calls, 'validation')?.facts.map((f) => [f.shape, f.payload.ledgerIndex]);
        expect(validations).toEqual([
            ['changelog', 2],
            ['sample', 4],
            ['sample', 5],
        ]);
    });

    it('records dropped sample facts as a collector_event', async () => {
        const { sink, calls } = recordingSink();
        const writer = new Writer({ sink, logger: silentLogger(), maxBufferedFacts: 1, batchSize: 100, flushIntervalMs: 1000, now: fixedClock() });

        writer.enqueue(validationFact(1));
        writer.enqueue(validationFact(2)); // drops 1 oldest sample
        writer.enqueue(validationFact(3)); // drops another
        await writer.flush();

        const event = findCall(calls, 'collector_event')?.facts[0];
        expect(event?.shape).toBe('sample');
        if (event?.table !== 'collector_event') {
            throw new Error('expected a collector_event fact');
        }
        expect(event.payload.kind).toBe('writer_backpressure');
        expect(event.payload.subject).toBe('sample');
        expect(event.payload.reason).toBe('dropped 2 sample facts');
        expect(event.payload.observedAt).toEqual(new Date('2026-06-26T00:00:00.000Z'));
    });

    it('does not accumulate failed backpressure events beyond the sample buffer', async () => {
        const { sink, calls } = recordingSink('collector_event');
        const writer = new Writer({ sink, logger: silentLogger(), maxBufferedFacts: 1, batchSize: 100, flushIntervalMs: 1000, now: fixedClock() });

        writer.enqueue(validationFact(1));
        writer.enqueue(validationFact(2)); // creates one backpressure event, which fails to write
        await writer.flush();

        writer.enqueue(validationFact(3)); // drops the failed diagnostic event before it can pile up
        await writer.flush();

        const eventCalls = calls.filter(
            (call): call is RecordedCallFor<'collector_event'> => call.table === 'collector_event',
        );
        expect(eventCalls).toHaveLength(2);
        expect(eventCalls.map((c) => c.facts.map((f) => f.shape))).toEqual([['sample'], ['sample']]);
        expect(eventCalls.map((c) => c.facts.length)).toEqual([1, 1]);
    });

    it('never drops changelog facts even when over capacity', async () => {
        const { sink, calls } = recordingSink();
        const writer = new Writer({ sink, logger: silentLogger(), maxBufferedFacts: 2, batchSize: 100, flushIntervalMs: 1000, now: fixedClock() });

        writer.enqueue(validationFact(1, 'changelog'));
        writer.enqueue(validationFact(2, 'changelog'));
        writer.enqueue(validationFact(3, 'changelog'));
        await writer.flush();

        const validations = findCall(calls, 'validation')?.facts.map((f) => f.payload.ledgerIndex);
        expect(validations).toEqual([1, 2, 3]);
        expect(calls.some((c) => c.table === 'collector_event')).toBe(false);
    });

    it('drains remaining facts on stop', async () => {
        const { sink, calls } = recordingSink();
        const writer = new Writer({ sink, logger: silentLogger(), maxBufferedFacts: 100, batchSize: 100, flushIntervalMs: 100000 });
        await writer.start();

        writer.enqueue(ledgerFact(1));
        await writer.stop();

        expect(calls).toHaveLength(1);
        expect(calls[0].facts).toHaveLength(1);
    });

    it('isolates sink failures per table', async () => {
        let errors = 0;
        const logger = silentLogger();
        logger.error = (() => void errors++) as typeof logger.error;
        const { sink, calls } = recordingSink('validation');
        const writer = new Writer({ sink, logger, maxBufferedFacts: 100, batchSize: 100, flushIntervalMs: 1000 });

        writer.enqueue(validationFact(1));
        writer.enqueue(ledgerFact(2));
        await writer.flush();

        expect(errors).toBe(1);
        expect(calls.some((c) => c.table === 'ledger')).toBe(true);
    });

    it('retries failed batches on a later flush', async () => {
        let errors = 0;
        let failValidation = true;
        const logger = silentLogger();
        logger.error = (() => void errors++) as typeof logger.error;
        const calls: RecordedCall[] = [];
        const sink: FactSink = async (batch) => {
            recordBatch(calls, batch);
            if (batch.table === 'validation' && failValidation) {
                failValidation = false;
                throw new Error('sink failed for validation');
            }
        };
        const writer = new Writer({ sink, logger, maxBufferedFacts: 100, batchSize: 100, flushIntervalMs: 1000 });

        writer.enqueue(validationFact(1, 'changelog'));
        writer.enqueue(ledgerFact(2));
        await writer.flush();
        await writer.flush();

        expect(errors).toBe(1);
        expect(calls.map((c) => c.table)).toEqual(['validation', 'ledger', 'validation']);
        const retried = calls[2];
        if (retried?.table !== 'validation') {
            throw new Error('expected retried validation facts');
        }
        expect(retried.facts.map((f) => f.payload.ledgerIndex)).toEqual([1]);
    });

    it('reapplies sample capacity when a failed in-flight batch is requeued', async () => {
        let release: () => void = () => undefined;
        const gate = new Promise<void>((resolve) => {
            release = resolve;
        });
        let failValidation = true;
        const validationBatchSizes: number[] = [];
        const sink: FactSink = async (batch) => {
            if (batch.table !== 'validation') {
                return;
            }
            validationBatchSizes.push(batch.facts.length);
            if (failValidation) {
                failValidation = false;
                await gate;
                throw new Error('sink failed for validation');
            }
        };
        const writer = new Writer({ sink, logger: silentLogger(), maxBufferedFacts: 3, batchSize: 3, flushIntervalMs: 1000 });

        writer.enqueue(validationFact(1));
        writer.enqueue(validationFact(2));
        writer.enqueue(validationFact(3));
        const firstFlush = writer.flush();
        writer.enqueue(validationFact(4));
        writer.enqueue(validationFact(5));
        writer.enqueue(validationFact(6));
        release();
        await firstFlush;
        await writer.flush();

        expect(validationBatchSizes).toEqual([3, 3]);
    });
});
