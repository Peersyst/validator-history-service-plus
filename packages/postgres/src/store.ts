import {
    internFirstSeen,
    type CollectorEvent,
    type LedgerClose,
    type ValidationObservation,
} from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import { createDb } from './db.ts';
import { insertValidatorIdentities } from './repositories/identity.ts';
import { insertLedgers } from './repositories/ledgers.ts';
import { insertCollectorEvents } from './repositories/ops.ts';
import { insertValidations } from './repositories/validators.ts';

export interface ObserverStore {
    ping(): Promise<void>;
    writeLedgerCloses(ledgers: LedgerClose[]): Promise<void>;
    writeValidationObservations(validations: ValidationObservation[]): Promise<void>;
    writeCollectorEvents(events: CollectorEvent[]): Promise<void>;
    close(): Promise<void>;
}

export function createPostgresStore(connectionString: string): ObserverStore {
    const { db, close } = createDb(connectionString);

    return {
        // Force the lazy pool to open a connection so startup fails fast on an unreachable DB.
        async ping() {
            await db.execute(sql`select 1`);
        },

        async writeLedgerCloses(ledgers) {
            await insertLedgers(db, ledgers);
        },

        async writeValidationObservations(validations) {
            await db.transaction(async (tx) => {
                await insertValidatorIdentities(
                    tx,
                    internFirstSeen(
                        validations.map((v) => ({ masterKey: v.validatorMasterKey, firstSeen: v.arrivalTime })),
                        (i) => i.masterKey,
                    ),
                );
                await insertValidations(tx, validations);
            });
        },

        async writeCollectorEvents(events) {
            await insertCollectorEvents(db, events);
        },

        close,
    };
}
