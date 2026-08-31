import { describe, it, expect, jest } from '@jest/globals';
import {
    classifyManifestSequence,
    parseLedgerHash,
    parseLedgerIndex,
    parseManifestSequence,
    parseValidatorMasterPublicKey,
    Result,
} from '@vhs-plus/domain';
import { makeUnlProbeResultEvent, UnlProbeOutcome } from '@vhs-plus/facts';
import type { Fact, FactBatch, FactForType, PersistFactBatch } from '@vhs-plus/facts';
import type { ErrorLogFields, LogFields, Logger } from '../../src/runtime/logger.ts';
import { Writer, WriterDrainError, WriterNotAcceptingError, WriterQueueFullError } from '../../src/writer/writer.ts';
import { silentLogger } from '../support/logger.ts';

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
    const classified = classifyManifestSequence(result.value);
    if (classified.revoked) {
        throw new Error('writer manifest fact fixture must use an active sequence');
    }
    return classified.seq;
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
    readonly [Table in Fact['factType']]: { readonly factType: Table; readonly facts: FactForType<Table>[] };
}[Fact['factType']];

type RecordedCallFor<Table extends Fact['factType']> = Extract<RecordedCall, { readonly factType: Table }>;

function recordBatch(calls: RecordedCall[], batch: FactBatch): void {
    switch (batch.factType) {
        case 'ledger_branch':
            calls.push({ factType: batch.factType, facts: [...batch.facts] });
            break;
        case 'validation':
            calls.push({ factType: batch.factType, facts: [...batch.facts] });
            break;
        case 'collector_event':
            calls.push({ factType: batch.factType, facts: [...batch.facts] });
            break;
        case 'unl_probe_result':
            calls.push({ factType: batch.factType, facts: [...batch.facts] });
            break;
        case 'manifest':
            calls.push({ factType: batch.factType, facts: [...batch.facts] });
            break;
        case 'validator_status':
            calls.push({ factType: batch.factType, facts: [...batch.facts] });
            break;
        case 'amendment_vote':
            calls.push({ factType: batch.factType, facts: [...batch.facts] });
            break;
        case 'node_probe':
            calls.push({ factType: batch.factType, facts: [...batch.facts] });
            break;
        case 'observer_status':
            calls.push({ factType: batch.factType, facts: [...batch.facts] });
            break;
        case 'stream_network_mismatch':
            calls.push({ factType: batch.factType, facts: [...batch.facts] });
            break;
        default: {
            const unhandledBatch: never = batch;
            throw new Error(`Unhandled fact batch: ${String(unhandledBatch)}`);
        }
    }
}

function findCall<Type extends Fact['factType']>(
    calls: readonly RecordedCall[],
    factType: Type,
): RecordedCallFor<Type> | undefined {
    return calls.find((call): call is RecordedCallFor<Type> => call.factType === factType);
}

// Records every (table, facts) the writer hands to persistence, optionally failing one table.
function recordingPersistFactBatch(failTable?: Fact['factType']): {
    persistFactBatch: PersistFactBatch;
    calls: RecordedCall[];
} {
    const calls: RecordedCall[] = [];
    const persistFactBatch: PersistFactBatch = async (batch) => {
        recordBatch(calls, batch);
        if (batch.factType === failTable) {
            throw new Error(`persist failed for ${batch.factType}`);
        }
    };
    return { persistFactBatch, calls };
}

interface CapturedLog {
    readonly level: 'debug' | 'info' | 'warn' | 'error';
    readonly fields: ErrorLogFields;
    readonly message: string;
}

function recordingLogger(): { logger: Logger; logs: CapturedLog[]; errorCount: () => number } {
    const logs: CapturedLog[] = [];
    const capture =
        (level: CapturedLog['level']) =>
        (fields: LogFields | ErrorLogFields, message: string): void => {
            logs.push({ level, fields, message });
        };
    return {
        logger: { debug: capture('debug'), info: capture('info'), warn: capture('warn'), error: capture('error') },
        logs,
        errorCount: () => logs.filter((log) => log.level === 'error').length,
    };
}

const ledgerBranchFact = (id: number): FactForType<'ledger_branch'> => ({
    factType: 'ledger_branch',
    payload: {
        ledgerIndex: ledgerIndex(id),
        closeTime: observedAt,
        ledgerHash: ledgerHash(id),
        txnCount: id,
        firstCorroboratedAt: observedAt,
    },
});

const validationFact = (id: number): FactForType<'validation'> => ({
    factType: 'validation',
    payload: {
        validatorMasterKey,
        ledgerIndex: ledgerIndex(id),
        ledgerHash: ledgerHash(id),
        status: 'full',
        signingTime: null,
        arrivalTime: observedAt,
    },
});

const unlProbeResultFact = (): FactForType<'unl_probe_result'> =>
    makeUnlProbeResultEvent({
        observedAt,
        subject: 'https://publisher.example/',
        outcome: UnlProbeOutcome.timeout,
    });

// Manifest is a changelog table in shapeByFactType, so these facts exercise the never-drop path.
const manifestFact = (seq: number): FactForType<'manifest'> => ({
    factType: 'manifest',
    payload: {
        manifest: {
            evidence: 'claim',
            masterKey: validatorMasterKey,
            seq: manifestSeq(seq),
            observedAt,
            signingKey: null,
            domain: null,
            revoked: false,
        },
        reportingNodePublicKey: null,
    },
});

describe('writer', () => {
    it('flushes facts grouped by their target table', async () => {
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
        });

        writer.enqueue(validationFact(1));
        writer.enqueue(ledgerBranchFact(2));
        writer.enqueue(validationFact(3));
        await writer.flush();

        const validations = findCall(calls, 'validation');
        const ledgerBranches = findCall(calls, 'ledger_branch');
        expect(calls).toHaveLength(2);
        expect(validations?.facts.map((f) => f.payload.ledgerIndex)).toEqual([1, 3]);
        expect(ledgerBranches?.facts.map((f) => f.payload.ledgerIndex)).toEqual([2]);
    });

    it('does nothing when the queue is empty', async () => {
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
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
            logger: silentLogger,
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
                logger: silentLogger,
                maxBufferedFacts: 100,
                batchSize: 100,
                flushIntervalMs: 100,
            });
            await writer.start();

            writer.enqueue(ledgerBranchFact(1));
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
            logger: silentLogger,
            maxBufferedFacts: 3,
            batchSize: 100,
            flushIntervalMs: 1000,
            now: fixedClock(),
        });

        writer.enqueue(validationFact(1)); // oldest sample, dropped
        writer.enqueue(ledgerBranchFact(2)); // corroborated branch, never dropped
        writer.enqueue(validationFact(3)); // dropped
        writer.enqueue(validationFact(4));
        writer.enqueue(validationFact(5)); // pushes length to 5 over capacity 3
        await writer.flush();

        const validations = findCall(calls, 'validation')?.facts.map((f) => f.payload.ledgerIndex);
        expect(validations).toEqual([4, 5]);
        expect(findCall(calls, 'ledger_branch')?.facts.map((f) => f.payload.ledgerIndex)).toEqual([2]);
    });

    it('never evicts a UNL result and lets it evict the oldest sample under pressure', async () => {
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: 2,
            batchSize: 100,
            flushIntervalMs: 1000,
            now: fixedClock(),
        });

        writer.enqueue(validationFact(1));
        writer.enqueue(unlProbeResultFact());
        writer.enqueue(validationFact(2));
        await writer.flush();

        expect(findCall(calls, 'validation')?.facts.map((fact) => fact.payload.ledgerIndex)).toEqual([2]);
        expect(findCall(calls, 'unl_probe_result')?.facts).toEqual([unlProbeResultFact()]);
    });

    it('records dropped sample facts as a collector_event', async () => {
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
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
        if (event?.factType !== 'collector_event') {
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
            logger: silentLogger,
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
            (call): call is RecordedCallFor<'collector_event'> => call.factType === 'collector_event',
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

        const manifests = findCall(calls, 'manifest')?.facts.map((f) => f.payload.manifest.seq);
        expect(manifests).toEqual([1, 2]);
        expect(errorCount()).toBe(1);
        expect(calls.some((c) => c.factType === 'collector_event')).toBe(false);
    });

    it('fails loudly when a UNL result reaches changelog-only saturation', async () => {
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: 2,
            batchSize: 100,
            flushIntervalMs: 1000,
        });

        writer.enqueue(manifestFact(1));
        writer.enqueue(manifestFact(2));
        expect(() => writer.enqueue(unlProbeResultFact())).toThrow(WriterQueueFullError);
        await writer.flush();

        expect(findCall(calls, 'unl_probe_result')).toBeUndefined();
    });

    it('drains remaining facts on stop', async () => {
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 100000,
        });
        await writer.start();

        writer.enqueue(ledgerBranchFact(1));
        await writer.stop();

        expect(calls).toHaveLength(1);
        const [call] = calls;
        expect(call?.facts).toHaveLength(1);
    });

    it('retries requeued facts during stop until the queue is empty', async () => {
        let attempts = 0;
        const persistFactBatch: PersistFactBatch = async () => {
            attempts++;
            if (attempts === 1) {
                throw new Error('transient database failure');
            }
        };
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
            drainRetryDelayMs: 1,
        });
        await writer.start();
        writer.enqueue(ledgerBranchFact(1));

        await writer.stop();

        expect(attempts).toBe(2);
    });

    it('retries the original fact after stalled-flush escalation during shutdown', async () => {
        let attempts = 0;
        const calls: RecordedCall[] = [];
        const writer = new Writer({
            persistFactBatch: async (batch) => {
                recordBatch(calls, batch);
                attempts++;
                if (attempts <= 5) {
                    throw new Error('database unavailable');
                }
            },
            logger: silentLogger,
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
            drainRetryDelayMs: 1,
            now: fixedClock(),
        });
        await writer.start();
        writer.enqueue(ledgerBranchFact(1));

        await writer.stop();

        expect(attempts).toBe(6);
        expect(calls).toHaveLength(6);
        expect(calls.every((call) => call.factType === 'ledger_branch' && call.facts.length === 1)).toBe(true);
    });

    it('reports the retained fact count when cancellation follows shutdown stall escalation', async () => {
        const controller = new AbortController();
        let attempts = 0;
        const writer = new Writer({
            persistFactBatch: async () => {
                attempts++;
                if (attempts === 5) {
                    controller.abort(new Error('shutdown budget exhausted'));
                }
                throw new Error('database unavailable');
            },
            logger: silentLogger,
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
            drainRetryDelayMs: 1,
            now: fixedClock(),
        });
        await writer.start();
        writer.enqueue(ledgerBranchFact(1));

        await expect(writer.stop({ signal: controller.signal })).rejects.toEqual(
            expect.objectContaining({
                _tag: 'WriterDrainFailed',
                queuedFacts: 1,
                attempts: 5,
                lastErrorTag: 'Error',
            }),
        );
    });

    it('rejects shutdown with the pending fact count when cancellation expires', async () => {
        const controller = new AbortController();
        let attempted = false;
        const writer = new Writer({
            persistFactBatch: async () => {
                attempted = true;
                throw new Error('database unavailable');
            },
            logger: silentLogger,
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
            drainRetryDelayMs: 60_000,
        });
        await writer.start();
        writer.enqueue(ledgerBranchFact(1));

        const stopped = writer.stop({ signal: controller.signal });
        await flush();
        expect(attempted).toBe(true);
        controller.abort(new Error('shutdown budget exhausted'));

        await expect(stopped).rejects.toEqual(
            expect.objectContaining({
                _tag: 'WriterDrainFailed',
                queuedFacts: 1,
                attempts: 1,
                lastErrorTag: 'Error',
            }),
        );
        expect(() => writer.enqueue(ledgerBranchFact(2))).toThrow(WriterNotAcceptingError);
        const error = await stopped.catch((cause: unknown) => cause);
        expect(error).toBeInstanceOf(WriterDrainError);
        expect(error).not.toHaveProperty('cause');
    });

    it('shares concurrent stop calls and drains a fact accepted during an active flush', async () => {
        let release: () => void = () => undefined;
        const gate = new Promise<void>((resolve) => {
            release = resolve;
        });
        let first = true;
        const persisted: number[] = [];
        const writer = new Writer({
            persistFactBatch: async (batch) => {
                if (first) {
                    first = false;
                    await gate;
                }
                if (batch.factType === 'ledger_branch') {
                    persisted.push(...batch.facts.map((fact) => Number(fact.payload.ledgerIndex)));
                }
            },
            logger: silentLogger,
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
            drainRetryDelayMs: 1,
        });
        await writer.start();
        writer.enqueue(ledgerBranchFact(1));
        const activeFlush = writer.flush();
        writer.enqueue(ledgerBranchFact(2));

        const firstStop = writer.stop();
        const secondStop = writer.stop();
        expect(secondStop).toBe(firstStop);
        release();

        await activeFlush;
        await firstStop;
        expect(persisted).toEqual([1, 2]);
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
        writer.enqueue(ledgerBranchFact(2));
        await writer.flush();

        expect(errorCount()).toBe(1);
        expect(calls.some((c) => c.factType === 'ledger_branch')).toBe(true);
    });

    it('retries failed batches on a later flush', async () => {
        let failValidation = true;
        const { logger, errorCount } = recordingLogger();
        const calls: RecordedCall[] = [];
        const persistFactBatch: PersistFactBatch = async (batch) => {
            recordBatch(calls, batch);
            if (batch.factType === 'validation' && failValidation) {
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
        writer.enqueue(ledgerBranchFact(2));
        await writer.flush();
        await writer.flush();

        expect(errorCount()).toBe(1);
        expect(calls.map((c) => c.factType)).toEqual(['validation', 'ledger_branch', 'validation']);
        const retried = calls[2];
        if (retried?.factType !== 'validation') {
            throw new Error('expected retried validation facts');
        }
        expect(retried.facts.map((f) => f.payload.ledgerIndex)).toEqual([1]);
    });

    it('rate-limits repeated flush errors by table and tag and logs recovery', async () => {
        let nowMs = Date.parse('2026-06-26T00:00:00.000Z');
        let errorTag = 'PostgresUnavailable';
        let shouldFail = true;
        const { logger, logs } = recordingLogger();
        const writer = new Writer({
            persistFactBatch: async () => {
                if (shouldFail) {
                    throw Object.assign(new Error('database failure details'), { _tag: errorTag });
                }
            },
            logger,
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
            now: () => new Date(nowMs),
        });

        writer.enqueue(validationFact(1));
        await writer.flush();
        await writer.flush();

        expect(logs.filter((log) => log.level === 'error')).toHaveLength(1);
        expect(logs[0]).toEqual(
            expect.objectContaining({
                level: 'error',
                message: 'writer flush failed',
                fields: expect.objectContaining({
                    data: expect.objectContaining({ factType: 'validation', errorTag: 'PostgresUnavailable' }),
                }),
            }),
        );

        nowMs += 60_000;
        await writer.flush();
        const summary = logs.find((log) => log.message === 'writer flush still failing');
        expect(summary).toEqual(
            expect.objectContaining({
                level: 'error',
                fields: {
                    module: 'writer',
                    data: {
                        factType: 'validation',
                        count: 1,
                        errorTag: 'PostgresUnavailable',
                        failures: 3,
                        suppressedCount: 1,
                    },
                },
            }),
        );

        errorTag = 'PostgresTimeout';
        await writer.flush();
        expect(logs.filter((log) => log.message === 'writer flush failed')).toHaveLength(2);

        shouldFail = false;
        await writer.flush();
        const recoveries = logs.filter((log) => log.message === 'writer flush recovered');
        expect(recoveries).toHaveLength(2);
        expect(recoveries.map((log) => log.fields.data?.errorTag)).toEqual(['PostgresUnavailable', 'PostgresTimeout']);

        shouldFail = true;
        writer.enqueue(validationFact(2));
        await writer.flush();
        expect(logs.filter((log) => log.message === 'writer flush failed')).toHaveLength(3);
    });

    it('drops (never throws) a sample enqueued while the queue is saturated over capacity by changelog facts', async () => {
        // Drive the queue past capacity with changelog-only facts through the real requeue path (a failed
        // in-flight flush prepends its batch on top of facts enqueued meanwhile), not by hacking internals.
        let releaseGate: () => void = () => undefined;
        const gate = new Promise<void>((resolve) => {
            releaseGate = resolve;
        });
        let firstManifest = true;
        const calls: RecordedCall[] = [];
        const persistFactBatch: PersistFactBatch = async (batch) => {
            recordBatch(calls, batch);
            if (batch.factType === 'manifest') {
                if (firstManifest) {
                    firstManifest = false;
                    await gate;
                }
                throw new Error('persist failed for manifest');
            }
        };
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: 2,
            batchSize: 100,
            flushIntervalMs: 1000,
            now: fixedClock(),
        });

        writer.enqueue(manifestFact(1));
        writer.enqueue(manifestFact(2));
        const firstFlush = writer.flush(); // in-flight, gated inside the failing manifest persist
        writer.enqueue(manifestFact(3));
        writer.enqueue(manifestFact(4));
        releaseGate();
        await firstFlush; // requeue leaves 4 changelog facts, over capacity 2, with nothing evictable

        // A changelog fact would still throw here, but a sample must not: it is dropped and counted instead.
        expect(() => writer.enqueue(validationFact(9))).not.toThrow();
        await writer.flush();

        const backpressure = findCall(calls, 'collector_event')?.facts[0];
        if (backpressure?.factType !== 'collector_event') {
            throw new Error('expected a backpressure collector_event fact');
        }
        expect(backpressure.payload.kind).toBe('writer_backpressure');
        expect(backpressure.payload.count).toBe(1);
    });

    it('escalates a stalled table once per streak and re-escalates after a success resets it', async () => {
        let validationShouldFail = true;
        const calls: RecordedCall[] = [];
        const persistFactBatch: PersistFactBatch = async (batch) => {
            recordBatch(calls, batch);
            if (batch.factType === 'validation' && validationShouldFail) {
                throw new Error('persist failed for validation');
            }
        };
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
            now: fixedClock(),
        });

        const stalledEvents = () =>
            calls
                .filter((c): c is RecordedCallFor<'collector_event'> => c.factType === 'collector_event')
                .flatMap((c) => c.facts)
                .filter((f) => f.payload.kind === 'writer_flush_stalled');

        await writer.start();
        writer.enqueue(validationFact(1));
        // Five failing flushes reach the escalation threshold. A sixth delivers the queued diagnostic.
        for (let i = 0; i < 6; i++) {
            await writer.flush();
        }

        expect(stalledEvents()).toHaveLength(1);
        expect(stalledEvents()[0]?.payload.subject).toBe('validation');
        expect(stalledEvents()[0]?.payload.count).toBe(5);

        // One success resets the streak, so a fresh run of failures escalates again (proving no latch).
        validationShouldFail = false;
        await writer.flush();
        validationShouldFail = true;
        writer.enqueue(validationFact(2));
        for (let i = 0; i < 6; i++) {
            await writer.flush();
        }

        expect(stalledEvents()).toHaveLength(2);
        validationShouldFail = false;
        await writer.stop();
    });

    it('reapplies sample capacity when a failed in-flight batch is requeued', async () => {
        let release: () => void = () => undefined;
        const gate = new Promise<void>((resolve) => {
            release = resolve;
        });
        let failValidation = true;
        const validationBatchSizes: number[] = [];
        const persistFactBatch: PersistFactBatch = async (batch) => {
            if (batch.factType !== 'validation') {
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
            logger: silentLogger,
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

    it('splits a group larger than batchSize into multiple bounded persist calls, order preserved', async () => {
        const { persistFactBatch, calls } = recordingPersistFactBatch();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: 100,
            batchSize: 2,
            flushIntervalMs: 1000,
        });

        for (let i = 1; i <= 5; i++) {
            writer.enqueue(validationFact(i));
        }
        // batchSize 2 auto-flushes mid-enqueue and grabs the first pair. Drain the rest with repeated flushes.
        for (let i = 0; i < 4; i++) {
            await writer.flush();
        }

        const validationCalls = calls.filter((c): c is RecordedCallFor<'validation'> => c.factType === 'validation');
        // Every persisted chunk respects the batchSize bound.
        expect(validationCalls.every((c) => c.facts.length <= 2)).toBe(true);
        // At least one chunk carries more than one fact, proving real chunking rather than one-fact-at-a-time.
        expect(validationCalls.some((c) => c.facts.length > 1)).toBe(true);
        // Concatenated chunks preserve enqueue order with nothing lost or duplicated.
        expect(validationCalls.flatMap((c) => c.facts.map((f) => f.payload.ledgerIndex))).toEqual([1, 2, 3, 4, 5]);
    });

    it('requeues the failed chunk and unsent remainder, retrying without re-persisting committed chunks', async () => {
        let failSecondChunk = true;
        const validationChunks: number[][] = [];
        const persistFactBatch: PersistFactBatch = async (batch) => {
            if (batch.factType !== 'validation') {
                return;
            }
            const ids = batch.facts.map((f) => Number(f.payload.ledgerIndex));
            // Fail only the first attempt of the second chunk ([3, 4]). The committed first chunk must not resend.
            if (failSecondChunk && ids.includes(3)) {
                failSecondChunk = false;
                throw new Error('persist failed for validation');
            }
            validationChunks.push([...ids]);
        };
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: 100,
            batchSize: 2,
            flushIntervalMs: 1000,
        });

        for (let i = 1; i <= 5; i++) {
            writer.enqueue(validationFact(i));
        }
        for (let i = 0; i < 5; i++) {
            await writer.flush();
        }

        // [1, 2] committed once, [3, 4] re-attempted after its failure, [5] last. Nothing lost or duplicated.
        expect(validationChunks).toEqual([[1, 2], [3, 4], [5]]);
    });

    it('increments the failure streak once per flush even when a group splits into many chunks, and resets on success', async () => {
        let hold: () => void = () => undefined;
        const gate = new Promise<void>((resolve) => {
            hold = resolve;
        });
        let gated = true;
        let failValidation = true;
        const calls: RecordedCall[] = [];
        const persistFactBatch: PersistFactBatch = async (batch) => {
            recordBatch(calls, batch);
            if (batch.factType === 'validation' && gated) {
                gated = false;
                await gate; // pin the first auto-flush so all four facts land in one requeued group
            }
            if (batch.factType === 'validation' && failValidation) {
                throw new Error('persist failed for validation');
            }
        };
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: 100,
            batchSize: 2,
            flushIntervalMs: 1000,
            now: fixedClock(),
        });

        const stalledEvents = () =>
            calls
                .filter((c): c is RecordedCallFor<'collector_event'> => c.factType === 'collector_event')
                .flatMap((c) => c.facts)
                .filter((f) => f.payload.kind === 'writer_flush_stalled');

        for (let i = 1; i <= 4; i++) {
            writer.enqueue(validationFact(i));
        }
        hold();
        await writer.flush(); // settle the gated flush: [1, 2] fails, requeues, queue = [1, 2, 3, 4], streak = 1

        // Group of 4 splits into two chunks per flush. Each failing flush increments the streak by exactly one.
        await writer.flush(); // streak 2
        await writer.flush(); // streak 3
        await writer.flush(); // streak 4
        expect(stalledEvents()).toHaveLength(0); // a per-chunk increment would have escalated by now
        await writer.flush(); // streak 5 -> escalate, enqueues the diagnostic
        await writer.flush(); // delivers the queued writer_flush_stalled event

        expect(stalledEvents()).toHaveLength(1);
        expect(stalledEvents()[0]?.payload.subject).toBe('validation');
        expect(stalledEvents()[0]?.payload.count).toBe(5);

        // One success clears the streak, so a fresh run of failures must escalate again (no latch).
        failValidation = false;
        await writer.flush();
        failValidation = true;
        writer.enqueue(validationFact(99));
        for (let i = 0; i < 6; i++) {
            await writer.flush();
        }

        expect(stalledEvents()).toHaveLength(2);
    });

    it('compacts thousands of requeued facts in one pass: oldest samples dropped, changelog kept, count exact', async () => {
        const cap = 1000;
        let release: () => void = () => undefined;
        const gate = new Promise<void>((resolve) => {
            release = resolve;
        });
        let gated = true;
        let failValidation = true;
        const { persistFactBatch, calls } = ((): {
            persistFactBatch: PersistFactBatch;
            calls: RecordedCall[];
        } => {
            const recorded: RecordedCall[] = [];
            const fn: PersistFactBatch = async (batch) => {
                if (batch.factType === 'validation' && gated) {
                    gated = false;
                    await gate; // hold the in-flight flush so the meanwhile-enqueued batch is present at requeue
                }
                if (batch.factType === 'validation' && failValidation) {
                    throw new Error('persist failed for validation');
                }
                recordBatch(recorded, batch); // record only committed batches, so calls reflect what survived
            };
            return { persistFactBatch: fn, calls: recorded };
        })();
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: cap,
            batchSize: 100000, // above cap: one chunk per group, so the whole batch fails and requeues at once
            flushIntervalMs: 1000,
            now: fixedClock(),
        });

        // First batch fills the queue with sample facts, then a gated in-flight flush grabs them all.
        for (let i = 1; i <= cap; i++) {
            writer.enqueue(validationFact(i));
        }
        const firstFlush = writer.flush();

        // Meanwhile, enqueue a fresh capacity worth: a few changelog manifests plus newer validations.
        for (let s = 1; s <= 5; s++) {
            writer.enqueue(manifestFact(s));
        }
        for (let i = cap + 1; i <= cap + (cap - 5); i++) {
            writer.enqueue(validationFact(i));
        }

        release();
        await firstFlush; // requeue prepends 1000 failed validations onto 1000 queued facts, overflowing by 1000

        // Let the assertion flush persist what survived compaction.
        failValidation = false;
        await writer.flush();

        const backpressure = calls
            .filter((c): c is RecordedCallFor<'collector_event'> => c.factType === 'collector_event')
            .flatMap((c) => c.facts)
            .find((f) => f.payload.kind === 'writer_backpressure');
        // Exactly the 1000 overflow facts were dropped, all oldest samples.
        expect(backpressure?.payload.count).toBe(cap);

        const persistedValidations = calls
            .filter((c): c is RecordedCallFor<'validation'> => c.factType === 'validation')
            .flatMap((c) => c.facts.map((f) => Number(f.payload.ledgerIndex)));
        // The 1000 oldest samples (indices 1..1000) were dropped. The newer batch survives.
        expect(persistedValidations).not.toContain(1);
        expect(persistedValidations).not.toContain(cap);
        expect(persistedValidations).toContain(cap + 1);
        expect(persistedValidations.length).toBe(cap - 5);

        const persistedManifests = calls
            .filter((c): c is RecordedCallFor<'manifest'> => c.factType === 'manifest')
            .flatMap((c) => c.facts.map((f) => f.payload.manifest.seq));
        // Every changelog fact is preserved through compaction.
        expect(persistedManifests).toEqual([1, 2, 3, 4, 5]);
    });

    it('coalesces concurrent flush callers onto one in-flight drain, then drains facts enqueued meanwhile', async () => {
        let releaseGate: () => void = () => undefined;
        const gate = new Promise<void>((resolve) => {
            releaseGate = resolve;
        });
        let gated = true;
        const calls: RecordedCall[] = [];
        const persistFactBatch: PersistFactBatch = async (batch) => {
            if (batch.factType === 'validation' && gated) {
                gated = false;
                await gate; // pin the first drain in flight so concurrent flush() calls must coalesce
            }
            recordBatch(calls, batch);
        };
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: 100,
            batchSize: 100,
            flushIntervalMs: 1000,
        });

        writer.enqueue(validationFact(1));
        const firstFlush = writer.flush(); // starts the gated in-flight drain of fact 1
        const secondFlush = writer.flush();
        // The second caller shares the single in-flight drain rather than starting a competing one.
        expect(secondFlush).toBe(firstFlush);

        // A fact enqueued while the drain is gated belongs to a later flush, not the in-flight batch.
        writer.enqueue(validationFact(2));

        releaseGate();
        await firstFlush;
        await secondFlush;

        const persistedIndices = () =>
            calls
                .filter((c): c is RecordedCallFor<'validation'> => c.factType === 'validation')
                .flatMap((c) => c.facts.map((f) => f.payload.ledgerIndex));

        // Coalescing means fact 1 was persisted exactly once. Fact 2 was not part of that drain.
        expect(persistedIndices()).toEqual([1]);

        // A subsequent flush drains what was enqueued while the single in-flight drain was running.
        await writer.flush();
        expect(persistedIndices()).toEqual([1, 2]);
    });
});
