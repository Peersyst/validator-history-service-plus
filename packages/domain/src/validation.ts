import type { LedgerHash } from './values/ledger-hash.ts';
import type { LedgerIndex } from './values/ledger-index.ts';
import type { ValidatorMasterPublicKey } from './values/validator-public-key.ts';

export type ValidationStatus = 'full' | 'partial';

/** One validation the observer saw a validator publish for a ledger. `full` carries a signing time. `partial` may not. */
export interface ValidationObservation {
    readonly validatorMasterKey: ValidatorMasterPublicKey;
    readonly ledgerIndex: LedgerIndex;
    readonly ledgerHash: LedgerHash;
    readonly status: ValidationStatus;
    readonly signingTime: Date | null;
    readonly arrivalTime: Date;
}
