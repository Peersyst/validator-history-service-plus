import {
    makeBackpressureEvent,
    makeWriterFlushStalledEvent,
    shapeByFactType,
    type Fact,
    type FactBatch,
    type FactShape,
    type PersistFactBatch,
} from '@vhs-plus/facts';
import { safeErrorTag } from '../runtime/error-tag.ts';
import type { Component, ShutdownContext } from '../runtime/lifecycle.ts';
import type { Logger } from '../runtime/logger.ts';
import { sleepOrAbort } from '../runtime/sleep.ts';
import { FactQueue } from './fact-queue.ts';
import { FlushFailureMonitor } from './flush-failure-monitor.ts';

export interface FactWriter {
    enqueue(fact: Fact): void;
}

/** Thrown when a non-droppable fact cannot enter the bounded writer queue. */
export class WriterQueueFullError extends Error {
    readonly _tag = 'WriterQueueFull' as const;
    readonly factType: Fact['factType'];
    readonly shape: FactShape;
    readonly queuedFacts: number;
    readonly maxBufferedFacts: number;

    constructor(args: {
        readonly factType: Fact['factType'];
        readonly shape: FactShape;
        readonly queuedFacts: number;
        readonly maxBufferedFacts: number;
    }) {
        super('Writer queue is full');
        this.name = 'WriterQueueFullError';
        this.factType = args.factType;
        this.shape = args.shape;
        this.queuedFacts = args.queuedFacts;
        this.maxBufferedFacts = args.maxBufferedFacts;
    }
}

/** Raised when a producer tries to enqueue after writer shutdown has begun. */
export class WriterNotAcceptingError extends Error {
    readonly _tag = 'WriterNotAccepting' as const;
    readonly state: 'stopping' | 'stopped';

    constructor(state: 'stopping' | 'stopped') {
        super(`Writer is not accepting facts while ${state}`);
        this.name = 'WriterNotAcceptingError';
        this.state = state;
    }
}

/** Raised when shutdown cancellation expires before the writer queue is durably empty. */
export class WriterDrainError extends Error {
    readonly _tag = 'WriterDrainFailed' as const;
    readonly queuedFacts: number;
    readonly attempts: number;
    readonly lastErrorTag: string;

    constructor(args: { readonly queuedFacts: number; readonly attempts: number; readonly lastErrorTag: string }) {
        super('Writer could not drain before shutdown cancellation');
        this.name = 'WriterDrainError';
        this.queuedFacts = args.queuedFacts;
        this.attempts = args.attempts;
        this.lastErrorTag = args.lastErrorTag;
    }
}

/** Construction options for {@link Writer}. `now` is an injectable clock for drop-event timestamps. */
export interface WriterOptions {
    readonly persistFactBatch: PersistFactBatch;
    readonly logger: Logger;
    readonly maxBufferedFacts: number; // emergency queue limit before dropping oldest samples
    readonly batchSize: number; // queue depth that triggers an immediate flush
    readonly flushIntervalMs: number; // flush cadence regardless of size
    readonly drainRetryDelayMs?: number; // delay between shutdown retry attempts (default 100ms)
    readonly now?: () => Date; // injectable clock for drop-event timestamps
}

type FactType = Fact['factType'];
type WriterState = 'idle' | 'running' | 'stopping' | 'stopped';

interface FactGroup {
    readonly factType: FactType;
    readonly facts: Fact[];
}

/**
 * Bounded in-process queue between collectors and Postgres. Collectors `enqueue` typed facts
 * without awaiting the database. The writer flushes them in batches grouped by fact type. Under
 * overload it drops the oldest `sample` facts (never `changelog`) and records the loss as a
 * `collector_event` so operators can see ingestion gaps.
 */
export class Writer implements Component, FactWriter {
    readonly name = 'writer';
    private readonly persistFactBatch: PersistFactBatch;
    private readonly logger: Logger;
    private readonly maxBufferedFacts: number;
    private readonly batchSize: number;
    private readonly flushIntervalMs: number;
    private readonly drainRetryDelayMs: number;
    private readonly now: () => Date;

    private readonly queue = new FactQueue();
    private readonly flushFailures: FlushFailureMonitor;
    private droppedSinceFlush = 0;
    private timer?: NodeJS.Timeout | undefined;
    private flushing?: Promise<void> | undefined;
    private state: WriterState = 'idle';
    private stopPromise: Promise<void> | undefined;
    private drainAttempts = 0;
    private lastFlushErrorTag: string | undefined;

    constructor(opts: WriterOptions) {
        this.persistFactBatch = opts.persistFactBatch;
        this.logger = opts.logger;
        this.maxBufferedFacts = opts.maxBufferedFacts;
        this.batchSize = opts.batchSize;
        this.flushIntervalMs = opts.flushIntervalMs;
        this.drainRetryDelayMs = opts.drainRetryDelayMs ?? 100;
        this.now = opts.now ?? (() => new Date());
        this.flushFailures = new FlushFailureMonitor(this.logger, this.now);
    }

    enqueue(fact: Fact): void {
        if (this.state === 'stopping' || this.state === 'stopped') {
            throw new WriterNotAcceptingError(this.state);
        }
        if (
            this.queue.length >= this.maxBufferedFacts &&
            shapeByFactType[fact.factType] === 'changelog' &&
            !this.queue.hasSamples()
        ) {
            this.rejectFullQueue(fact);
        }

        this.queue.append(fact);
        if (this.queue.length > this.maxBufferedFacts) {
            this.dropOldestSamples();
        }
        if (this.queue.length > this.maxBufferedFacts) {
            // Still over capacity after evicting every droppable sample: the queue is saturated by
            // changelog facts. A changelog fact must never be silently dropped, so reject it. A sample
            // enqueue must never throw -> the incoming sample was already dropped and counted by
            // dropOldestSamples above, so just return.
            if (shapeByFactType[fact.factType] === 'changelog') {
                this.queue.removeNewest();
                this.rejectFullQueue(fact);
            }
            return;
        }
        if (this.queue.length >= this.batchSize) {
            // Detached flush: rejection-safe because doFlush handles every persistence failure per-group in
            // flushGroup, so the detached flush never rejects.
            void this.flush();
        }
    }

    async start(): Promise<void> {
        if (this.state !== 'idle') {
            throw new Error(`Writer cannot start while ${this.state}`);
        }
        this.state = 'running';
        // Detached periodic flush: rejection-safe for the same reason as enqueue (flushGroup catches
        // every persistence failure), so the interval callback never sees a rejected promise.
        this.timer = setInterval(() => void this.flush(), this.flushIntervalMs);
    }

    /** Stop accepting facts and retry persistence until the queue is empty or cancellation expires. */
    stop(ctx?: ShutdownContext): Promise<void> {
        if (this.stopPromise !== undefined) {
            return this.stopPromise;
        }
        this.state = 'stopping';
        if (this.timer) {
            clearInterval(this.timer);
            this.timer = undefined;
        }
        const signal = ctx?.signal ?? new AbortController().signal;
        this.stopPromise = this.drain(signal).then(
            () => {
                this.state = 'stopped';
            },
            (cause: unknown) => {
                this.state = 'stopped';
                throw new WriterDrainError({
                    queuedFacts: this.queue.length,
                    attempts: this.drainAttempts,
                    lastErrorTag: this.lastFlushErrorTag ?? safeErrorTag(cause),
                });
            },
        );
        return this.stopPromise;
    }

    /**
     * The controlled-flush seam: drain the queue once, coalescing concurrent callers onto a single
     * in-flight flush. Called by {@link Writer.stop} and by deterministic tests. `enqueue` and
     * `start` trigger it fire-and-forget.
     */
    flush(): Promise<void> {
        if (this.flushing) {
            return this.flushing;
        }
        if (this.queue.length === 0 && this.droppedSinceFlush === 0) {
            return Promise.resolve();
        }
        const run = this.doFlush().finally(() => {
            this.flushing = undefined;
        });
        this.flushing = run;
        return run;
    }

    private async drain(signal: AbortSignal): Promise<void> {
        while (this.flushing !== undefined || this.queue.length > 0 || this.droppedSinceFlush > 0) {
            if (signal.aborted) {
                throw signal.reason;
            }

            const flush = this.flushing ?? this.flush();
            this.drainAttempts++;
            await waitForPromiseOrAbort(flush, signal);

            if (this.flushing === undefined && this.queue.length === 0 && this.droppedSinceFlush === 0) {
                return;
            }
            await sleepOrAbort(this.drainRetryDelayMs, signal, { onAbort: 'reject' });
        }
    }

    private async doFlush(): Promise<void> {
        const batch = this.queue.takeAll();
        const dropped = this.droppedSinceFlush;
        this.droppedSinceFlush = 0;

        const groups: FactGroup[] = [];
        for (const fact of batch) {
            appendGroupedFact(groups, fact);
        }
        if (dropped > 0) {
            // One summary event per flush keeps the diagnostic channel from amplifying the overload
            // it reports. The dropped count is stored separately for SQL aggregation.
            appendGroupedFact(groups, makeBackpressureEvent({ observedAt: this.now(), dropped }));
        }

        const failed: Fact[] = [];
        for (const group of groups) {
            await this.flushGroup(group, failed);
        }
        this.queue.prependAll(failed);
        if (this.queue.length > this.maxBufferedFacts) {
            this.dropOldestSamples();
        }
    }

    private async flushGroup(group: FactGroup, failed: Fact[]): Promise<void> {
        if (group.facts.length === 0) {
            return;
        }
        // Bounded statements: Postgres caps bind parameters per statement, and a failed batch requeues
        // whole, so an oversized same-type batch would be retried at the same oversized size forever and
        // never succeed. Slicing into batchSize chunks keeps every statement inside the cap (runtime
        // config bounds WRITER_BATCH_SIZE to MAX_FACT_ROWS_PER_INSERT, the widest queued fact-row limit),
        // so a transient stall cannot become a permanent per-type stall. Chunks
        // persist in order. The first chunk failure requeues that chunk plus the group's unsent remainder
        // (preserving order) and stops this group, so already-committed chunks are never resent. The streak
        // counts at most one failed flush per fact type because we return on the first failing chunk.
        for (let start = 0; start < group.facts.length; start += this.batchSize) {
            const chunk = group.facts.slice(start, start + this.batchSize);
            try {
                await this.persistFactBatch(toFactBatch({ factType: group.factType, facts: chunk }));
            } catch (error: unknown) {
                failed.push(...group.facts.slice(start));
                const errorTag = safeErrorTag(error);
                const failedFactType = group.factType;
                this.lastFlushErrorTag = errorTag;
                const failure = this.flushFailures.recordFailure({
                    factType: failedFactType,
                    count: group.facts.length - start,
                    errorTag,
                    error,
                });
                if (failure.reachedStallThreshold) {
                    this.escalateStalledFlush(failedFactType, failure.streak);
                }
                return;
            }
        }
        this.flushFailures.recordSuccess(group.factType);
    }

    // Fire once, at the exact flush that reaches the streak threshold, not on every failure after it, so a
    // persistent outage escalates a single time until a success resets the streak. While running, the diagnostic
    // drains through the normal fact path. During shutdown, logging is sufficient because enqueue is closed and
    // the already-accepted failed facts must be restored for the next drain attempt.
    private escalateStalledFlush(factType: FactType, streak: number): void {
        this.logger.error(
            { module: 'writer', data: { factType, count: streak } },
            'writer flush stalled: consecutive failures reached escalation threshold',
        );
        if (this.state !== 'stopping' && this.state !== 'stopped') {
            this.enqueue(
                makeWriterFlushStalledEvent({ observedAt: this.now(), factType, consecutiveFailures: streak }),
            );
        }
    }

    // Drop oldest sample facts until back below the emergency memory limit. Changelog facts are never dropped, so a
    // queue saturated with changelog can exceed capacity rather than lose a value change. The queue keeps sample-only
    // links so each eviction is constant time even when changelog and sample facts are interleaved.
    private dropOldestSamples(): void {
        const excess = this.queue.length - this.maxBufferedFacts;
        let dropped = 0;
        while (dropped < excess && this.queue.dropOldestSample()) {
            dropped++;
        }
        this.droppedSinceFlush += dropped;
    }

    private rejectFullQueue(fact: Fact): never {
        const error = new WriterQueueFullError({
            factType: fact.factType,
            shape: shapeByFactType[fact.factType],
            queuedFacts: this.queue.length,
            maxBufferedFacts: this.maxBufferedFacts,
        });
        this.logger.error(
            {
                module: 'writer',
                err: error,
                data: {
                    factType: error.factType,
                    shape: error.shape,
                    queuedFacts: error.queuedFacts,
                    maxBufferedFacts: error.maxBufferedFacts,
                },
            },
            'writer queue full',
        );
        throw error;
    }
}

function waitForPromiseOrAbort(promise: Promise<void>, signal: AbortSignal): Promise<void> {
    if (signal.aborted) {
        return Promise.reject(signal.reason);
    }
    return new Promise<void>((resolve, reject) => {
        const onAbort = (): void => {
            cleanup();
            reject(signal.reason);
        };
        const cleanup = (): void => signal.removeEventListener('abort', onAbort);
        signal.addEventListener('abort', onAbort, { once: true });
        promise.then(
            () => {
                cleanup();
                resolve();
            },
            (cause: unknown) => {
                cleanup();
                reject(cause);
            },
        );
    });
}

function appendGroupedFact(groups: FactGroup[], fact: Fact): void {
    const group = groups.find((candidate) => candidate.factType === fact.factType);
    if (group === undefined) {
        groups.push({ factType: fact.factType, facts: [fact] });
        return;
    }
    group.facts.push(fact);
}

/**
 * Convert one fact-type group into a batch. Every fact in group.facts must have the same fact type as
 * group.factType. appendGroupedFact is the only builder for FactGroup, and it appends a fact only to an
 * existing group with the same type or to a new group seeded from that fact.
 */
function toFactBatch(group: FactGroup): FactBatch {
    return { factType: group.factType, facts: group.facts } as FactBatch;
}
