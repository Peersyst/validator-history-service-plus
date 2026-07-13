import { ledgerHashToString, type LedgerHash } from '@vhs-plus/domain';

// Identity of an observed ledger branch. Quorum corroboration and backfill matching
// must derive this key identically, so it lives in exactly one place.
export function ledgerBranchKey(branch: {
    readonly ledgerHash: LedgerHash;
    readonly closeTime: Date;
    readonly txnCount: number;
}): string {
    return `${ledgerHashToString(branch.ledgerHash)}\0${branch.closeTime.getTime()}\0${branch.txnCount}`;
}
