import type {
    CollectorEvent,
    LedgerClose,
    NodeCoverageObservation,
    NodeObservation,
    NodeStateObservation,
    NodeVersionObservation,
    ValidationObservation,
} from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import { createDb } from './db.ts';
import { insertNodeIdentities, insertValidatorIdentities } from './repositories/identity.ts';
import { insertLedgers, toLedgerRow } from './repositories/ledgers.ts';
import {
    appendNodeStates,
    appendNodeVersions,
    recordNodeCoverage as recordNodeCoverageRows,
    recordNodeObservations as recordNodeObservationRows,
    toNodeAnchors,
    toNodeStateRow,
    toNodeVersionRow,
} from './repositories/nodes.ts';
import {
    finishOpenCrawl,
    insertCollectorEvents,
    insertCrawlStart,
    reapInterruptedCrawls,
    toCollectorEventRow,
    type CrawlFinishResult,
} from './repositories/ops.ts';
import { insertValidations, toValidationRow, toValidatorAnchors } from './repositories/validators.ts';

/**
 * The app-facing write surface for observer facts. It accepts domain observation types and hides
 * Drizzle and Postgres entirely, so callers (the writer, tests) depend on this contract, not on SQL.
 */
export interface ObserverStore {
    ping(): Promise<void>;
    writeLedgerCloses(ledgers: LedgerClose[]): Promise<void>;
    writeValidationObservations(validations: ValidationObservation[]): Promise<void>;
    writeCollectorEvents(events: CollectorEvent[]): Promise<void>;
    writeNodeVersions(versions: NodeVersionObservation[]): Promise<void>;
    writeNodeStates(states: NodeStateObservation[]): Promise<void>;
    recordNodeObservations(observations: readonly NodeObservation[]): Promise<void>;
    recordNodeCoverage(coverage: readonly NodeCoverageObservation[]): Promise<void>;
    startCrawl(args: { startedAt: Date }): Promise<void>;
    endCrawl(args: { finishedAt: Date; nodesDiscovered: number; result: CrawlFinishResult }): Promise<void>;
    close(): Promise<void>;
}

/** Construct an {@link ObserverStore} backed by a lazy Postgres connection pool for the given URL. */
export function createPostgresStore(connectionString: string): ObserverStore {
    const { db, close } = createDb(connectionString);

    return {
        // Force the lazy pool to open a connection so startup fails fast on an unreachable DB.
        async ping() {
            await db.execute(sql`select 1`);
        },

        async writeLedgerCloses(ledgers) {
            await insertLedgers(db, ledgers.map(toLedgerRow));
        },

        async writeValidationObservations(validations) {
            await db.transaction(async (tx) => {
                await insertValidatorIdentities(tx, toValidatorAnchors(validations));
                await insertValidations(tx, validations.map(toValidationRow));
            });
        },

        async writeCollectorEvents(events) {
            await insertCollectorEvents(db, events.map(toCollectorEventRow));
        },

        // Direct changelog append path for pre-decided node_version/node_state facts. The crawl path uses
        // recordNodeObservations so the data layer can compare against current DB state.
        async writeNodeVersions(versions) {
            await db.transaction(async (tx) => {
                await insertNodeIdentities(tx, toNodeAnchors(versions));
                await appendNodeVersions(tx, versions.map(toNodeVersionRow));
            });
        },

        async writeNodeStates(states) {
            await db.transaction(async (tx) => {
                await insertNodeIdentities(tx, toNodeAnchors(states));
                await appendNodeStates(tx, states.map(toNodeStateRow));
            });
        },

        // One crawl's node observations: compare version/state with latest persisted values and
        // apply coverage against its current epoch in the same node-history write path.
        async recordNodeObservations(observations) {
            await recordNodeObservationRows(db, observations);
        },

        // node_coverage is a read-current-then-update write the append-only queue cannot model, so it
        // goes straight through the facade per crawl (must-not-drop), the same reasoning as crawl_run.
        async recordNodeCoverage(coverage) {
            await recordNodeCoverageRows(db, coverage);
        },

        // crawl_run lifecycle is written directly through the facade (not the Writer): low-rate,
        // must-not-drop, two-phase. startCrawl reaps any orphan then opens a run, in one transaction.
        async startCrawl(args) {
            await db.transaction(async (tx) => {
                await reapInterruptedCrawls(tx, args.startedAt);
                await insertCrawlStart(tx, args.startedAt);
            });
        },

        async endCrawl(args) {
            await finishOpenCrawl(db, args);
        },

        close,
    };
}
