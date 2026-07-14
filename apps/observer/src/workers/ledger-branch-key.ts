import { ledgerHashToString, type LedgerHash } from '@vhs-plus/domain';

const LEDGER_BRANCH_CORROBORATION_FRACTION = 0.1;
const MIN_LEDGER_BRANCH_CORROBORATING_SOURCES = 2;

/** Calculate the independent-source threshold required to corroborate a complete ledger branch. */
export function ledgerBranchCorroborationThreshold(sourceCount: number): number {
    return Math.max(
        MIN_LEDGER_BRANCH_CORROBORATING_SOURCES,
        Math.ceil(sourceCount * LEDGER_BRANCH_CORROBORATION_FRACTION),
    );
}

// Identity of an observed ledger branch. Quorum corroboration and backfill matching
// must derive this key identically, so it lives in exactly one place.
export function ledgerBranchKey(branch: {
    readonly ledgerHash: LedgerHash;
    readonly closeTime: Date;
    readonly txnCount: number;
}): string {
    return `${ledgerHashToString(branch.ledgerHash)}\0${branch.closeTime.getTime()}\0${branch.txnCount}`;
}
