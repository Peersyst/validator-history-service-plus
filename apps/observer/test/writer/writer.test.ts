import { describe, it, expect, jest } from '@jest/globals';
import {
    parseLedgerHash,
    parseLedgerIndex,
    parseManifestSequence,
    parseValidatorMasterPublicKey,
    Result,
} from '@vhs-plus/domain';
import type { Fact, FactBatch, FactForTable } from '@vhs-plus/facts';
import pino from 'pino';
import type { Logger } from '../../src/runtime/logger.ts';
import { Writer, WriterQueueFullError, type PersistFactBatch } from '../../src/writer/writer.ts';

const silentLogger = (): pino.Logger => pino({ level: 'silent' });

const flush = (): Promise<void> => new Promise<void>((resolve) => setImmediate(resolve));

const fixedClock = (): (() => Date) => () => new Date('2026-06-26T00:00:00.000Z');
const observedAt = new Date('2026-06-26T00:00:00.000Z');

function ledgerIndex(value: number) {
    const result = parseLedgerIndex(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function ledgerHash(id: number) {
    const result = parseLedgerHash(id.toString(16).toUpperCase().padStart(64, '0'));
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

// Captured from the public validations stream of a real node.
const validatorMasterKey = (() => {
    const result = parseValidatorMasterPublicKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf');
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
})();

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
        case 'node_version':
            calls.push({ table: batch.table, facts: [...batch.facts] });
            break;
        case 'node_state':
            calls.push({ table: batch.table, facts: [...batch.facts] });
            break;
        case 'manifest':
            calls.push({ table: batch.table, facts: [...batch.facts] });
            break;
        case 'validator_status':
            calls.push({ table: batch.table, facts: [...batch.facts] });
            break;
        case 'amendment_vote':
            calls.push({ table: batch.table, facts: [...batch.facts] });
            break;
        case 'observer_status':
            calls.push({ table: batch.table, facts: [...batch.facts] });
            break;
        default: {
            const unhandledBatch: never = batch;
            throw new Error(`Unhandled fact batch: ${String(unhandledBatch)}`);
        }
    }
}

function findCall<Table extends Fact['table']>(
    calls: readonly RecordedCall[],
    table: Table,
): RecordedCallFor<Table> | undefined {
    return calls.find((call): call is RecordedCallFor<Table> => call.table === table);
}

// Records every (table, facts) the writer hands to persistence, optionally failing one table.
function recordingPersistFactBatch(failTable?: Fact['table']): {
    persistFactBatch: PersistFactBatch;
    calls: RecordedCall[];
} {
    const calls: RecordedCall[] = [];
    const persistFactBatch: PersistFactBatch = async (batch) => {
        recordBatch(calls, batch);
        if (batch.table === failTable) {
            throw new Error(`persist failed for ${batch.table}`);
        }
    };
    return { persistFactBatch, calls };
}

function recordingLogger(): { logger: Logger; errorCount: () => number } {
    let errors = 0;
    return {
        logger: {
            debug() {},
            info() {},
            warn() {},
            error() {
                errors++;
            },
        },
        errorCount: () => errors,
    };
}

const ledgerFact = (id: number): FactForTable<'ledger'> => ({
    table: 'ledger',
    observedAt,
    payload: {
        ledgerIndex: ledgerIndex(id),
        closeTime: observedAt,
        ledgerHash: ledgerHash(id),
        txnCount: id,
    },
});

const validationFact = (id: number): FactForTable<'validation'> => ({
    table: 'validation',
    observedAt,
    payload: {
        validatorMasterKey,
        ledgerIndex: ledgerIndex(id),
        ledgerHash: ledgerHash(id),
        status: 'full',
        arrivalTime: observedAt,
    },
});

// Manifest is a changelog table in shapeByTable, so these facts exercise the never-drop path.
const manifestFact = (seq: number): FactForTable<'manifest'> => ({
    table: 'manifest',
    observedAt,
    payload: {
        masterKey: validatorMasterKey,
        seq: manifestSeq(seq),
        observedAt,
        signingKey: null,
        domain: null,
        revoked: false,
    },
});

describe('writer', () => {
    it('flushes facts grouped by their target table', async () => {
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger(),
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
        });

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
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger(),
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
        });

        await writer.flush();

        expect(calls).toHaveLength(0);
    });

    it('flushes automatically once the batch size is reached', async () => {
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger(),
            maxBufferedFacts: 100,
            batchSize: 2,
            flushIntervalMs: 1000,
        });

        writer.enqueue(validationFact(1));
        expect(calls).toHaveLength(0);
        writer.enqueue(validationFact(2));
        await flush();

        expect(calls).toHaveLength(1);
        const [call] = calls;
        expect(call?.facts).toHaveLength(2);
    });

    it('flushes on the time interval', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const { persistFactBatch, calls } = recordingPersistFactBatch();
            const writer = new Writer({
                persistFactBatch,
                logger: silentLogger(),
                maxBufferedFacts: 100,
                batchSize: 100,
                flushIntervalMs: 100,
            });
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
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger(),
            maxBufferedFacts: 3,
            batchSize: 100,
            flushIntervalMs: 1000,
            now: fixedClock(),
        });

        writer.enqueue(validationFact(1)); // oldest sample, dropped
        writer.enqueue(manifestFact(2)); // changelog table, never dropped
        writer.enqueue(validationFact(3)); // dropped
        writer.enqueue(validationFact(4));
        writer.enqueue(validationFact(5)); // pushes length to 5 over capacity 3
        await writer.flush();

        const validations = findCall(calls, 'validation')?.facts.map((f) => f.payload.ledgerIndex);
        expect(validations).toEqual([4, 5]);
        expect(findCall(calls, 'manifest')?.facts.map((f) => f.payload.seq)).toEqual([2]);
    });

    it('records dropped sample facts as a collector_event', async () => {
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger(),
            maxBufferedFacts: 1,
            batchSize: 100,
            flushIntervalMs: 1000,
            now: fixedClock(),
        });

        writer.enqueue(validationFact(1));
        writer.enqueue(validationFact(2)); // drops 1 oldest sample
        writer.enqueue(validationFact(3)); // drops another
        await writer.flush();

        const event = findCall(calls, 'collector_event')?.facts[0];
        if (event?.table !== 'collector_event') {
            throw new Error('expected a collector_event fact');
        }
        expect(event.payload.kind).toBe('writer_backpressure');
        expect(event.payload.subject).toBe('sample');
        expect(event.payload.reason).toBe('buffer_over_capacity');
        expect(event.payload.count).toBe(2);
        expect(event.payload.observedAt).toEqual(new Date('2026-06-26T00:00:00.000Z'));
    });

    it('does not accumulate failed backpressure events beyond the sample buffer', async () => {
        const { persistFactBatch, calls } = recordingPersistFactBatch('collector_event');
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger(),
            maxBufferedFacts: 1,
            batchSize: 100,
            flushIntervalMs: 1000,
            now: fixedClock(),
        });

        writer.enqueue(validationFact(1));
        writer.enqueue(validationFact(2)); // creates one backpressure event, which fails to write
        await writer.flush();

        writer.enqueue(validationFact(3)); // drops the failed diagnostic event before it can pile up
        await writer.flush();

        const eventCalls = calls.filter(
            (call): call is RecordedCallFor<'collector_event'> => call.table === 'collector_event',
        );
        expect(eventCalls).toHaveLength(2);
        expect(eventCalls.map((c) => c.facts.length)).toEqual([1, 1]);
    });

    it('rejects changelog facts when no sample can be dropped to stay within capacity', async () => {
        const { logger, errorCount } = recordingLogger();
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger,
            maxBufferedFacts: 2,
            batchSize: 100,
            flushIntervalMs: 1000,
            now: fixedClock(),
        });

        writer.enqueue(manifestFact(1));
        writer.enqueue(manifestFact(2));
        expect(() => writer.enqueue(manifestFact(3))).toThrow(WriterQueueFullError);
        await writer.flush();

        const manifests = findCall(calls, 'manifest')?.facts.map((f) => f.payload.seq);
        expect(manifests).toEqual([1, 2]);
        expect(errorCount()).toBe(1);
        expect(calls.some((c) => c.table === 'collector_event')).toBe(false);
    });

    it('drains remaining facts on stop', async () => {
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger(),
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 100000,
        });
        await writer.start();

        writer.enqueue(ledgerFact(1));
        await writer.stop();

        expect(calls).toHaveLength(1);
        const [call] = calls;
        expect(call?.facts).toHaveLength(1);
    });

    it('isolates persistence failures per table', async () => {
        const { logger, errorCount } = recordingLogger();
        const { persistFactBatch, calls } = recordingPersistFactBatch('validation');
        const writer = new Writer({
            persistFactBatch,
            logger,
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
        });

        writer.enqueue(validationFact(1));
        writer.enqueue(ledgerFact(2));
        await writer.flush();

        expect(errorCount()).toBe(1);
        expect(calls.some((c) => c.table === 'ledger')).toBe(true);
    });

    it('retries failed batches on a later flush', async () => {
        let failValidation = true;
        const { logger, errorCount } = recordingLogger();
        const calls: RecordedCall[] = [];
        const persistFactBatch: PersistFactBatch = async (batch) => {
            recordBatch(calls, batch);
            if (batch.table === 'validation' && failValidation) {
                failValidation = false;
                throw new Error('persist failed for validation');
            }
        };
        const writer = new Writer({
            persistFactBatch,
            logger,
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
        });

        writer.enqueue(validationFact(1));
        writer.enqueue(ledgerFact(2));
        await writer.flush();
        await writer.flush();

        expect(errorCount()).toBe(1);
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
        const persistFactBatch: PersistFactBatch = async (batch) => {
            if (batch.table !== 'validation') {
                return;
            }
            validationBatchSizes.push(batch.facts.length);
            if (failValidation) {
                failValidation = false;
                await gate;
                throw new Error('persist failed for validation');
            }
        };
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger(),
            maxBufferedFacts: 3,
            batchSize: 3,
            flushIntervalMs: 1000,
        });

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
