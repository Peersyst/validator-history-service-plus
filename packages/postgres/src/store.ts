import {
    internFirstSeen,
    type LedgerClose,
    type ValidationObservation,
} from '@vhs-plus/domain';
import { createDb } from './db.ts';
import { insertValidatorIdentities } from './repositories/identity.ts';
import { insertLedgers } from './repositories/ledgers.ts';
import { insertValidations } from './repositories/validators.ts';

export interface ObserverStore {
    writeLedgerCloses(ledgers: LedgerClose[]): Promise<void>;
    writeValidationObservations(validations: ValidationObservation[]): Promise<void>;
    close(): Promise<void>;
}

export function createPostgresStore(connectionString: string): ObserverStore {
    const { db, close } = createDb(connectionString);

    return {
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

        close,
    };
}
