import type { CollectorEvent, LedgerClose, ValidationObservation } from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import { createDb } from './db.ts';
import { insertValidatorIdentities } from './repositories/identity.ts';
import { insertLedgers, toLedgerRow } from './repositories/ledgers.ts';
import { insertCollectorEvents, toCollectorEventRow } from './repositories/ops.ts';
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

        close,
    };
}
