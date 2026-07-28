import { FactType, type PersistFactBatch } from '@vhs-plus/facts';
import { getTableColumns, type Table } from 'drizzle-orm';
import type { Db } from './db.ts';
import { recordCorroboratedLedgerBranches } from './repositories/ledgers.ts';
import { recordAmendmentVoteObservations } from './repositories/amendments.ts';
import { recordManifestObservations } from './repositories/manifests.ts';
import { recordNodeProbes } from './repositories/node-probes.ts';
import { recordStreamNetworkMismatchObservations } from './repositories/stream-network-mismatches.ts';
import { recordCollectorEvents, recordObserverStatusObservations } from './repositories/ops.ts';
import { recordValidationObservations, recordValidatorStatusObservations } from './repositories/validators.ts';
import {
    amendmentVote,
    collectorEvent,
    ledgerBranch,
    manifest,
    nodeProbe,
    observerStatus,
    streamNetworkMismatch,
    validation,
    validatorStatus,
} from './schema/index.ts';

// Postgres caps one statement at 65535 bind parameters, and the writer sends a same-type batch as a
// single persistence call. The widest primary insert projection bounds the generic batch size, so deriving
// the width here keeps physical statement limits inside Postgres. Counting defaulted columns a projection
// never sends (collector_event.id) only makes the bound conservative.
const primarySchemaByFactType = {
    [FactType.ledgerBranch]: ledgerBranch,
    [FactType.validation]: validation,
    [FactType.manifest]: manifest,
    [FactType.validatorStatus]: validatorStatus,
    [FactType.amendmentVote]: amendmentVote,
    [FactType.nodeProbe]: nodeProbe,
    [FactType.observerStatus]: observerStatus,
    [FactType.collectorEvent]: collectorEvent,
    [FactType.unlProbeResult]: collectorEvent,
    [FactType.streamNetworkMismatch]: streamNetworkMismatch,
} as const satisfies Readonly<Record<FactType, Table>>;

const widestFactRowColumns = Math.max(
    ...Object.values(primarySchemaByFactType).map((table) => Object.keys(getTableColumns(table)).length),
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
 * The writer-to-Postgres adapter: route one same-type batch to the repository workflow that owns
 * that fact family's persistence rules.
 */
export function createPersistFactBatch(db: Db, opts: PersistFactBatchOptions): PersistFactBatch {
    return async (batch) => {
        switch (batch.factType) {
            case FactType.ledgerBranch:
                return recordCorroboratedLedgerBranches(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case FactType.validation:
                return recordValidationObservations(
                    db,
                    batch.facts.map((f) => f.payload),
                    { observedAt: opts.now(), confirmedPartitions: opts.confirmedPartitions },
                );
            case FactType.collectorEvent:
            case FactType.unlProbeResult:
                return recordCollectorEvents(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case FactType.manifest:
                return recordManifestObservations(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case FactType.validatorStatus:
                return recordValidatorStatusObservations(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case FactType.amendmentVote:
                return recordAmendmentVoteObservations(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case FactType.nodeProbe:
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
            case FactType.observerStatus:
                return recordObserverStatusObservations(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case FactType.streamNetworkMismatch:
                return recordStreamNetworkMismatchObservations(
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
