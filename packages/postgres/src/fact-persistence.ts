import type { PersistFactBatch } from '@vhs-plus/facts';
import type { Db } from './db.ts';
import { recordLedgerCloses } from './repositories/ledgers.ts';
import { recordAmendmentVoteObservations } from './repositories/amendments.ts';
import { recordNodeStateObservations, recordNodeVersionObservations } from './repositories/nodes.ts';
import { recordCollectorEvents, recordObserverStatusObservations } from './repositories/ops.ts';
import {
    recordManifestObservations,
    recordValidationObservations,
    recordValidatorStatusObservations,
} from './repositories/validators.ts';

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
            case 'node_version':
                return recordNodeVersionObservations(
                    db,
                    batch.facts.map((f) => f.payload),
                );
            case 'node_state':
                return recordNodeStateObservations(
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
