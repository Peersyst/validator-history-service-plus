import type { PersistFactBatch } from '@vhs-plus/domain';
import type { ObserverStore } from './store.ts';

/**
 * The data layer's implementation of the writer<->Postgres seam: dispatch one table's batched facts
 * to its write path. Each fact's payload is the domain fact contract, and the store method it lands
 * in enforces that the payload stays assignable to the underlying insert shape. New tables get a
 * `case` here (and a matching domain payload type) as their collectors land.
 */
export function createPersistFactBatch(store: ObserverStore): PersistFactBatch {
    return async (batch) => {
        switch (batch.table) {
            case 'ledger':
                return store.writeLedgerCloses(batch.facts.map((f) => f.payload));
            case 'validation':
                return store.writeValidationObservations(batch.facts.map((f) => f.payload));
            case 'collector_event':
                return store.writeCollectorEvents(batch.facts.map((f) => f.payload));
            case 'node_version':
                return store.writeNodeVersions(batch.facts.map((f) => f.payload));
            case 'node_state':
                return store.writeNodeStates(batch.facts.map((f) => f.payload));
            default: {
                const unhandledBatch: never = batch;
                throw new Error(`Unhandled fact batch: ${String(unhandledBatch)}`);
            }
        }
    };
}
