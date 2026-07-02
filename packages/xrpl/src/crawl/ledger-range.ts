/** Parsed XRPL `complete_ledgers` coverage. */
export interface LedgerCoverage {
    /** Lowest retained ledger index across all ranges. */
    readonly oldest: number;
    /** Highest retained ledger index across all ranges. */
    readonly newest: number;
    /** Number of contiguous ranges (>1 means gapped coverage). */
    readonly rangeCount: number;
    /** Total retained ledgers (sum of span sizes), so gapped coverage is less than newest - oldest + 1. */
    readonly ledgerCount: number;
}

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

/**
 * Parse a rippled `complete_ledgers` string (e.g. "32570-12345678" or gapped
 * "100-108,200-210") into coverage. rippled's RangeSet serialization emits a single-ledger interval
 * as a bare number (e.g. "32569,32571-105323658"), so a bare integer part is a [n, n] range.
 * Tolerant by design: returns null for "empty", missing, or any malformed value, because this is
 * best-effort sample data from untrusted peers and one bad string must not abort a crawl.
 */
export function parseCompleteLedgers(input: string | null | undefined): LedgerCoverage | null {
    if (input == null) {
        return null;
    }
    const trimmed = input.trim();
    if (trimmed === '' || trimmed.toLowerCase() === 'empty') {
        return null;
    }

    const ranges: Array<readonly [number, number]> = [];
    for (const part of trimmed.split(',')) {
        const bounds = part.split('-');
        if (bounds.length !== 1 && bounds.length !== 2) {
            return null;
        }
        const startText = bounds[0];
        const endText = bounds.length === 1 ? startText : bounds[1];
        if (startText === undefined || endText === undefined) {
            return null;
        }
        if (!/^\d+$/.test(startText) || !/^\d+$/.test(endText)) {
            return null;
        }
        const start = Number(startText);
        const end = Number(endText);
        if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start < 0 || end < start) {
            return null;
        }
        ranges.push([start, end]);
    }
    if (ranges.length === 0) {
        return null;
    }

    let oldest = Number.POSITIVE_INFINITY;
    let newest = Number.NEGATIVE_INFINITY;
    let ledgerCount = 0;
    for (const [start, end] of ranges) {
        oldest = Math.min(oldest, start);
        newest = Math.max(newest, end);
        ledgerCount += end - start + 1;
    }

    return { oldest, newest, rangeCount: ranges.length, ledgerCount };
}
