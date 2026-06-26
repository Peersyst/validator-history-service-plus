import type { CollectorEvent, LedgerClose, ValidationObservation } from './observations.ts';

export type FactShape = 'sample' | 'changelog';

export type FactPayloadByTable = {
    readonly ledger: LedgerClose;
    readonly validation: ValidationObservation;
    readonly collector_event: CollectorEvent;
};

export type FactTable = keyof FactPayloadByTable;

export interface FactEnvelope<Table extends FactTable, Payload> {
    readonly table: Table;
    readonly shape: FactShape; // backpressure: drop oldest 'sample', never 'changelog'
    readonly observedAt: Date;
    readonly payload: Payload;
}

export type FactForTable<Table extends FactTable> = FactEnvelope<Table, FactPayloadByTable[Table]>;

export type Fact = {
    readonly [Table in FactTable]: FactForTable<Table>;
}[FactTable];

export interface FactBatchForTable<Table extends FactTable> {
    readonly table: Table;
    readonly facts: readonly FactForTable<Table>[];
}

export type FactBatch = {
    readonly [Table in FactTable]: FactBatchForTable<Table>;
}[FactTable];

// One flush of one table's facts. The only seam between the writer and Postgres: the data layer
// maps `table` to its insert path, so the writer stays IO-free and decoupled from SQL.
export type FactSink = (batch: FactBatch) => Promise<void>;
