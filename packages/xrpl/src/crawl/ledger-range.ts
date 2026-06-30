import { parseCompleteLedgers } from '@vhs-plus/domain';

/**
 * VHS ledger-range guard: a candidate peer is in range when its newest ledger is
 * within `threshold` of the listing node's newest. Missing/unparseable coverage on either side is
 * out of range, so the candidate is excluded entirely.
 */
export function ledgerInRange(
    listingNodeLedgers: string | null | undefined,
    candidateLedgers: string | null | undefined,
    threshold: number,
): boolean {
    const a = parseCompleteLedgers(listingNodeLedgers);
    const b = parseCompleteLedgers(candidateLedgers);
    if (a === null || b === null) {
        return false;
    }
    return Math.abs(a.newest - b.newest) <= threshold;
}
