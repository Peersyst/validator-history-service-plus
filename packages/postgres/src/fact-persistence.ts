import type { PersistFactBatch } from '@vhs-plus/facts';
import { getTableColumns } from 'drizzle-orm';
import type { Db } from './db.ts';
import { recordLedgerCloses } from './repositories/ledgers.ts';
import { recordAmendmentVoteObservations } from './repositories/amendments.ts';
import { recordManifestObservations } from './repositories/manifests.ts';
import { recordCollectorEvents, recordObserverStatusObservations } from './repositories/ops.ts';
import { recordValidationObservations, recordValidatorStatusObservations } from './repositories/validators.ts';
import {
    amendmentVote,
    collectorEvent,
    ledger,
    manifest,
    observerStatus,
    validation,
    validatorStatus,
} from './schema/index.ts';

// Postgres caps one statement at 65535 bind parameters, and the writer sends a same-table batch as a
// single multi-row INSERT, so (columns per row) x (rows) must stay under that cap. The widest queued
// fact table bounds what any insert projection can provide, so deriving the width from the schema keeps
// this correct when a fact family gains a column. Counting defaulted columns a projection never sends
// (collector_event.id) only makes the bound conservative.
const queuedFactTables = [ledger, validation, collectorEvent, manifest, validatorStatus, amendmentVote, observerStatus];
const widestFactRowColumns = Math.max(
    ...queuedFactTables.map((table) => Object.keys(getTableColumns(table)).length),
);
export const MAX_FACT_ROWS_PER_INSERT = Math.floor(65535 / widestFactRowColumns);

/**
 * The writer-to-Postgres adapter: route one same-table batch to the repository workflow that owns
 * that table family's persistence rules.
 */
export function createPersistFactBatch(db: Db): PersistFactBatch {
    return async (batch) => {
        switch (batch.table) {
            case 'ledger':
                return recordLedgerCloses(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case 'validation':
                return recordValidationObservations(
                    db,
                    batch.facts.map((f) => f.payload),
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
