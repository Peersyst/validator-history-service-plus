import type {
    CollectorEvent,
    LedgerClose,
    NodeStateObservation,
    NodeVersionObservation,
    ValidationObservation,
} from './observations.ts';

/**
 * A fact is one irreducible observation the observer sends to persistence, such as one observed
 * validation or one ledger close. `shape` describes retention and backpressure behavior: `sample`
 * facts are repeated observations that may be dropped, while `changelog` facts record value changes
 * and must not be dropped.
 */
export type FactShape = 'sample' | 'changelog';

/**
 * Tables accepted by the append-only writer.
 *
 * Stateful store-facade writes are intentionally excluded: they need current DB state, lifecycle
 * transitions, or must-not-drop behavior that the queued writer does not model.
 */
type FactPayloadByTable = {
    readonly ledger: LedgerClose;
    readonly validation: ValidationObservation;
    readonly node_version: NodeVersionObservation;
    readonly node_state: NodeStateObservation;
    readonly collector_event: CollectorEvent;
};

/** Allowed fact table names, derived from the table -> payload map. */
export type FactTable = keyof FactPayloadByTable;

type FactEnvelope<Table extends FactTable, Payload> = {
    readonly table: Table;
    readonly shape: FactShape;
    readonly observedAt: Date;
    readonly payload: Payload;
};

/** A fact for one specific table. The table name decides the payload type. */
export type FactForTable<Table extends FactTable> = FactEnvelope<Table, FactPayloadByTable[Table]>;

/** Any fact the writer can queue. Narrow on `table` to get the matching payload. */
export type Fact = {
    readonly [Table in FactTable]: FactForTable<Table>;
}[FactTable];

type FactBatchForTable<Table extends FactTable> = {
    readonly table: Table;
    readonly facts: readonly FactForTable<Table>[];
};

/** One same-table batch the writer hands to persistence. */
export type FactBatch = {
    readonly [Table in FactTable]: FactBatchForTable<Table>;
}[FactTable];

/**
 * One flush of one table's facts. The only seam between the writer and Postgres: the data layer
 * maps `table` to its insert path, so the writer stays IO-free and decoupled from SQL.
 */
export type PersistFactBatch = (batch: FactBatch) => Promise<void>;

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
