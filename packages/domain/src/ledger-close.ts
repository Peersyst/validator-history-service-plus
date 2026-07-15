import type { LedgerHash } from './values/ledger-hash.ts';
import type { LedgerIndex } from './values/ledger-index.ts';

/** Normalized XRPL ledger-close data before observer corroboration. */
export interface LedgerClose {
    readonly ledgerIndex: LedgerIndex;
    readonly closeTime: Date;
    readonly ledgerHash: LedgerHash;
    readonly txnCount: number;
}

/** One ledger branch whose index and hash crossed the observer's source-corroboration threshold. */
export interface CorroboratedLedgerBranch extends LedgerClose {
    readonly firstCorroboratedAt: Date;
}
