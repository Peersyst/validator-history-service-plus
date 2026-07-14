import type {
    AmendmentVoteSetObservation,
    CorroboratedLedgerBranch,
    ManifestObservation,
    NodeProbeObservation,
    ObserverStatusObservation,
    ValidationObservation,
    ValidatorStatusObservation,
} from '@vhs-plus/domain';
import type { CollectorEvent } from './collector-event.ts';

/**
 * A fact is one irreducible observation the observer sends to persistence, such as one observed
 * validation or one corroborated ledger branch. The shape describes retention and backpressure behavior:
 * `sample` facts are repeated observations that may be dropped, while `changelog` facts record value
 * changes and must not be dropped.
 */
export type FactShape = 'sample' | 'changelog';

/**
 * Tables accepted by the append-only writer.
 *
 * Stateful store-facade writes are intentionally excluded: they need current DB state, lifecycle
 * transitions, or must-not-drop behavior that the queued writer does not model.
 */
type FactPayloadByTable = {
    readonly ledger_branch: CorroboratedLedgerBranch;
    readonly validation: ValidationObservation;
    readonly manifest: ManifestObservation;
    readonly validator_status: ValidatorStatusObservation;
    readonly amendment_vote: AmendmentVoteSetObservation;
    readonly node_probe: NodeProbeObservation;
    readonly observer_status: ObserverStatusObservation;
    readonly collector_event: CollectorEvent;
};

/** Allowed fact table names, derived from the table to payload map. */
export type FactTable = keyof FactPayloadByTable;

/**
 * The one retention shape of each fact table. The table decides the shape, so facts do not carry a
 * shape field a caller could get wrong.
 */
export const shapeByTable = Object.freeze({
    ledger_branch: 'changelog',
    validation: 'sample',
    manifest: 'changelog',
    validator_status: 'changelog',
    amendment_vote: 'changelog',
    node_probe: 'sample',
    observer_status: 'sample',
    collector_event: 'sample',
} as const satisfies Readonly<Record<FactTable, FactShape>>);

type FactEnvelope<Table extends FactTable, Payload> = {
    readonly table: Table;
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
