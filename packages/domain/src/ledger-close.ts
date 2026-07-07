import type { LedgerHash } from './values/ledger-hash.ts';
import type { LedgerIndex } from './values/ledger-index.ts';

/** One observed ledger close. */
export interface LedgerClose {
    readonly ledgerIndex: LedgerIndex;
    readonly closeTime: Date;
    readonly ledgerHash: LedgerHash;
    readonly txnCount: number;
}
