import type { CrawlIncompleteReason, LedgerIndex } from '@vhs-plus/domain';
import type { FactForTable } from './envelope.ts';

/** Diagnostic event a collector (or the writer itself) records so ingestion health is queryable. */
export interface CollectorEvent {
    readonly observedAt: Date;
    readonly kind: string;
    readonly subject?: string | null;
    readonly ledgerIndex?: LedgerIndex | null;
    readonly reason?: string | null;
    readonly count?: number | null;
}

/** Diagnostic events the writer itself emits. `kind` stays an open set at the DB. */
export const WriterEvent = {
    kind: 'writer_backpressure',
    reason: 'buffer_over_capacity',
} as const;

/**
 * Build the diagnostic fact the writer emits after dropping sample facts under backpressure. It
 * stays `sample`-shaped because it is best-effort telemetry, not product history, so it remains
 * eligible for the same memory fuse it reports on. `reason` stays groupable, while `count` carries
 * the dropped fact total for SQL aggregation.
 */
export function makeBackpressureEvent(args: { observedAt: Date; dropped: number }): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        shape: 'sample',
        observedAt: args.observedAt,
        payload: {
            observedAt: args.observedAt,
            kind: WriterEvent.kind,
            subject: 'sample',
            reason: WriterEvent.reason,
            count: args.dropped,
        },
    };
}

/** Build the diagnostic fact emitted when a completed crawl did not reach a success result. */
export function makeCrawlIncompleteEvent(args: {
    readonly observedAt: Date;
    readonly reason: CrawlIncompleteReason;
    readonly failedFetches: number;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        shape: 'sample',
        observedAt: args.observedAt,
        payload: {
            observedAt: args.observedAt,
            kind: 'crawl_incomplete',
            subject: 'crawl',
            reason: args.reason,
            count: args.failedFetches,
        },
    };
}
