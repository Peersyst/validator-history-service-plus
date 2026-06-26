import type { FactBatch, FactForTable, FactSink, FactTable } from '@vhs-plus/domain';
import type { ObserverStore } from './store.ts';

type FactRoute<Table extends FactTable> = (facts: readonly FactForTable<Table>[]) => Promise<void>;

type FactRoutes = {
    readonly [Table in FactTable]: FactRoute<Table>;
};

// The data layer's implementation of the writer seam: route one table's batched facts to its
// write path. Each fact's payload is the domain fact contract, and the store method it lands in
// enforces that the payload stays assignable to the underlying insert shape. New tables get a
// route here (and a matching domain payload type) as their collectors land.
export function createFactSink(store: ObserverStore): FactSink {
    const routes = {
        ledger: (facts) => store.writeLedgerCloses(facts.map((f) => f.payload)),
        validation: (facts) => store.writeValidationObservations(facts.map((f) => f.payload)),
        collector_event: (facts) => store.writeCollectorEvents(facts.map((f) => f.payload)),
    } satisfies FactRoutes;

    return async (batch) => {
        await routeBatch(routes, batch);
    };
}

function routeBatch(routes: FactRoutes, batch: FactBatch): Promise<void> {
    // SAFETY: FactBatch ties table to facts at construction; routes is exhaustive for FactTable.
    const route = routes[batch.table] as (facts: typeof batch.facts) => Promise<void>;
    return route(batch.facts);
}
