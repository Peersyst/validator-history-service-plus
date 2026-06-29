import { makeBackpressureEvent, type Fact, type FactBatch, type PersistFactBatch } from '@vhs-plus/domain';
import type { Component } from '../runtime/lifecycle.ts';
import type { Logger } from '../runtime/logger.ts';

export type { PersistFactBatch };

/** Construction options for {@link Writer}. `now` is an injectable clock for drop-event timestamps. */
export interface WriterOptions {
    readonly persistFactBatch: PersistFactBatch;
    readonly logger: Logger;
    readonly maxBufferedFacts: number; // emergency queue limit before dropping oldest samples
    readonly batchSize: number; // queue depth that triggers an immediate flush
    readonly flushIntervalMs: number; // flush cadence regardless of size
    readonly now?: () => Date; // injectable clock for drop-event timestamps
}

type FactTable = Fact['table'];

interface FactGroup {
    readonly table: FactTable;
    readonly facts: Fact[];
}

/**
 * Bounded in-process queue between collectors and Postgres. Collectors `enqueue` typed facts
 * without awaiting the database. The writer flushes them in batches grouped by table. Under
 * overload it drops the oldest `sample` facts (never `changelog`) and records the loss as a
 * `collector_event` so operators can see ingestion gaps.
 */
export class Writer implements Component {
    readonly name = 'writer';
    private readonly persistFactBatch: PersistFactBatch;
    private readonly logger: Logger;
    private readonly maxBufferedFacts: number;
    private readonly batchSize: number;
    private readonly flushIntervalMs: number;
    private readonly now: () => Date;

    private queue: Fact[] = [];
    private droppedSinceFlush = 0;
    private timer?: NodeJS.Timeout | undefined;
    private flushing?: Promise<void> | undefined;
    private running = false;

    constructor(opts: WriterOptions) {
        this.persistFactBatch = opts.persistFactBatch;
        this.logger = opts.logger;
        this.maxBufferedFacts = opts.maxBufferedFacts;
        this.batchSize = opts.batchSize;
        this.flushIntervalMs = opts.flushIntervalMs;
        this.now = opts.now ?? (() => new Date());
    }

    enqueue(fact: Fact): void {
        this.queue.push(fact);
        if (this.queue.length > this.maxBufferedFacts) {
            this.dropOldestSamples();
        }
        if (this.queue.length >= this.batchSize) {
            // Detached flush: rejection-safe because doFlush handles every persistence failure per-group in
            // flushGroup, so the detached flush never rejects.
            void this.flush();
        }
    }

    async start(): Promise<void> {
        this.running = true;
        // Detached periodic flush: rejection-safe for the same reason as enqueue (flushGroup catches
        // every persistence failure), so the interval callback never sees a rejected promise.
        this.timer = setInterval(() => void this.flush(), this.flushIntervalMs);
    }

    async stop(): Promise<void> {
        if (!this.running) {
            return;
        }
        this.running = false;
        if (this.timer) {
            clearInterval(this.timer);
            this.timer = undefined;
        }
        await this.flushing; // let any in-flight flush settle
        await this.flush(); // final drain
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

    private async doFlush(): Promise<void> {
        const batch = this.queue;
        this.queue = [];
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
        this.queue = [...failed, ...this.queue];
        if (this.queue.length > this.maxBufferedFacts) {
            this.dropOldestSamples();
        }
    }

    private async flushGroup(group: FactGroup, failed: Fact[]): Promise<void> {
        if (group.facts.length === 0) {
            return;
        }
        try {
            await this.persistFactBatch(toFactBatch(group));
        } catch (error) {
            failed.push(...group.facts);
            this.logger.error({ table: group.table, count: group.facts.length, err: error }, 'writer flush failed');
        }
    }

    // Drop oldest sample facts until back below the emergency memory limit. Changelog facts are never dropped, so a
    // queue saturated with changelog can exceed capacity rather than lose a value change. Splices
    // in place (enqueue overflows one fact at a time) instead of rebuilding the whole queue.
    private dropOldestSamples(): void {
        let toRemove = this.queue.length - this.maxBufferedFacts;
        let i = 0;
        while (toRemove > 0 && i < this.queue.length) {
            const fact = this.queue[i];
            if (fact !== undefined && fact.shape === 'sample') {
                this.queue.splice(i, 1);
                this.droppedSinceFlush++;
                toRemove--;
            } else {
                i++;
            }
        }
    }
}

function appendGroupedFact(groups: FactGroup[], fact: Fact): void {
    const group = groups.find((candidate) => candidate.table === fact.table);
    if (group === undefined) {
        groups.push({ table: fact.table, facts: [fact] });
        return;
    }
    group.facts.push(fact);
}

/**
 * Convert one table group into a batch. Every fact in group.facts must have the same table as
 * group.table.
 */
function toFactBatch(group: FactGroup): FactBatch {
    return { table: group.table, facts: group.facts } as FactBatch;
}
