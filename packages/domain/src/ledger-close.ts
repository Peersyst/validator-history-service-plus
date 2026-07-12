import type { LedgerHash } from './values/ledger-hash.ts';
import type { LedgerIndex } from './values/ledger-index.ts';

/** Normalized XRPL ledger-close data before observer corroboration. */
export interface LedgerClose {
    readonly ledgerIndex: LedgerIndex;
    readonly closeTime: Date;
    readonly ledgerHash: LedgerHash;
    readonly txnCount: number;
    // Parent ledger hash when a source carries the header relationship, otherwise null. Live
    // `ledgerClosed` frames never carry it, so stream-sourced closes stay null until an exact-hash
    // `ledger` RPC enrichment fills it. It is ancestry context, never part of ledger identity.
    readonly parentHash: LedgerHash | null;
}

/** One ledger branch whose index and hash crossed the observer's source-corroboration threshold. */
export interface CorroboratedLedgerBranch extends LedgerClose {
    readonly firstCorroboratedAt: Date;
}

/** Identity of one corroborated ledger branch: index plus hash, matching the `ledger_branch` primary key. */
export interface LedgerBranchKey {
    readonly ledgerIndex: LedgerIndex;
    readonly ledgerHash: LedgerHash;
}
