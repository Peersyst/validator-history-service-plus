import type { FactTable, PersistFactBatch } from '@vhs-plus/facts';
import { getTableColumns, type Table } from 'drizzle-orm';
import type { Db } from './db.ts';
import { recordCorroboratedLedgerBranches } from './repositories/ledgers.ts';
import { recordAmendmentVoteObservations } from './repositories/amendments.ts';
import { recordManifestObservations } from './repositories/manifests.ts';
import { recordNodeProbes } from './repositories/node-probes.ts';
import { recordCollectorEvents, recordObserverStatusObservations } from './repositories/ops.ts';
import { recordValidationObservations, recordValidatorStatusObservations } from './repositories/validators.ts';
import {
    amendmentVote,
    collectorEvent,
    ledgerBranch,
    manifest,
    nodeProbe,
    observerStatus,
    validation,
    validatorStatus,
} from './schema/index.ts';

// Postgres caps one statement at 65535 bind parameters, and the writer sends a same-table batch as a
// single multi-row INSERT, so (columns per row) x (rows) must stay under that cap. The widest queued
// fact table bounds what any insert projection can provide, so deriving the width from the schema keeps
// this correct when a fact family gains a column. Counting defaulted columns a projection never sends
// (collector_event.id) only makes the bound conservative.
const schemaByFactTable = {
    ledger_branch: ledgerBranch,
    validation,
    manifest,
    validator_status: validatorStatus,
    amendment_vote: amendmentVote,
    node_probe: nodeProbe,
    observer_status: observerStatus,
    collector_event: collectorEvent,
} as const satisfies Readonly<Record<FactTable, Table>>;

const widestFactRowColumns = Math.max(
    ...Object.values(schemaByFactTable).map((table) => Object.keys(getTableColumns(table)).length),
);
export const MAX_FACT_ROWS_PER_INSERT = Math.floor(65535 / widestFactRowColumns);

/** Time and retention context used by sample admission paths, injected so they stay testable. */
export interface PersistFactBatchOptions {
    /** Injected clock, read once by validation diagnostics and node-probe admission. */
    readonly now: () => Date;
    /** Raw `node_probe` hot window in ms, feeding writable, rollup, and retained-raw boundaries. */
    readonly probeHotWindowMs: number;
    /** Store-lifetime names already confirmed in the live partition catalog. */
    readonly confirmedPartitions?: Set<string> | undefined;
    /** Raw probe hours changed since their last successful rollup rebuild. */
    readonly dirtyProbeRollupHourVersions?: Map<number, number> | undefined;
}

/**
 * The writer-to-Postgres adapter: route one same-table batch to the repository workflow that owns
 * that table family's persistence rules.
 */
export function createPersistFactBatch(db: Db, opts: PersistFactBatchOptions): PersistFactBatch {
    return async (batch) => {
        switch (batch.table) {
            case 'ledger_branch':
                return recordCorroboratedLedgerBranches(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case 'validation':
                return recordValidationObservations(
                    db,
                    batch.facts.map((f) => f.payload),
                    { observedAt: opts.now(), confirmedPartitions: opts.confirmedPartitions },
                );
            case 'collector_event':
                return recordCollectorEvents(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case 'manifest':
                return recordManifestObservations(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case 'validator_status':
                return recordValidatorStatusObservations(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case 'amendment_vote':
                return recordAmendmentVoteObservations(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case 'node_probe':
                return recordNodeProbes(
                    db,
                    batch.facts.map((f) => f.payload),
                    {
                        now: opts.now(),
                        hotWindowMs: opts.probeHotWindowMs,
                        confirmedPartitions: opts.confirmedPartitions,
                        dirtyRollupHourVersions: opts.dirtyProbeRollupHourVersions,
                    },
                );
            case 'observer_status':
                return recordObserverStatusObservations(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            default: {
                const unhandledBatch: never = batch;
                throw new Error(`Unhandled fact batch: ${String(unhandledBatch)}`);
            }
        }
    };
}
