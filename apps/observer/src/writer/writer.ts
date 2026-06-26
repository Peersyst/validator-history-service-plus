import type { Fact, FactBatch, FactForTable, FactSink } from '@vhs-plus/domain';
import type { Component } from '../runtime/lifecycle.ts';
import type { Logger } from '../runtime/logger.ts';

export type { FactSink };

export interface WriterOptions {
    sink: FactSink;
    logger: Logger;
    maxBufferedFacts: number; // emergency queue limit before dropping oldest samples
    batchSize: number; // queue depth that triggers an immediate flush
    flushIntervalMs: number; // flush cadence regardless of size
    now?: () => Date; // injectable clock for drop-event timestamps
}

type FactTable = Fact['table'];

interface FactGroup {
    readonly table: FactTable;
    readonly facts: Fact[];
}

// Bounded in-process queue between collectors and Postgres. Collectors `enqueue` typed facts
// without awaiting the database; the writer flushes them in batches grouped by table. Under
// overload it drops the oldest `sample` facts (never `changelog`) and records the loss as a
// `collector_event` so operators can see ingestion gaps.
export class Writer implements Component {
    readonly name = 'writer';
    private readonly sink: FactSink;
    private readonly logger: Logger;
    private readonly maxBufferedFacts: number;
    private readonly batchSize: number;
    private readonly flushIntervalMs: number;
    private readonly now: () => Date;

    private queue: Fact[] = [];
    private droppedSinceFlush = 0;
    private timer?: NodeJS.Timeout;
    private flushing?: Promise<void>;
    private running = false;

    constructor(opts: WriterOptions) {
        this.sink = opts.sink;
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
            void this.flush();
        }
    }

    async start(): Promise<void> {
        this.running = true;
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

    // Coalesces concurrent callers onto a single in-flight flush so the queue is drained once.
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
            appendGroupedFact(groups, this.backpressureEvent(dropped));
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
            await this.sink(toFactBatch(group));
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
            if (this.queue[i].shape === 'sample') {
                this.queue.splice(i, 1);
                this.droppedSinceFlush++;
                toRemove--;
            } else {
                i++;
            }
        }
    }

    // One summary event per flush keeps the diagnostic channel from amplifying the overload it
    // reports; the dropped count rides in `reason`. This stays sample-shaped because it is
    // best-effort telemetry, not product history, and must remain eligible for the memory fuse.
    private backpressureEvent(dropped: number): FactForTable<'collector_event'> {
        const observedAt = this.now();
        return {
            table: 'collector_event',
            shape: 'sample',
            observedAt,
            payload: {
                observedAt,
                kind: 'writer_backpressure',
                subject: 'sample',
                reason: `dropped ${dropped} sample facts`,
            },
        };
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

function toFactBatch(group: FactGroup): FactBatch {
    // SAFETY: appendGroupedFact only appends facts to the group matching fact.table.
    return { table: group.table, facts: group.facts } as FactBatch;
}
