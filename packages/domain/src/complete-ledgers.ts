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
 * Parse a rippled `complete_ledgers` string (e.g. "32570-12345678" or gapped
 * "100-108,200-210") into coverage. Tolerant by design: returns null for "empty", missing, or any
 * malformed value, because this is best-effort sample data from untrusted peers and one bad string
 * must not abort a crawl.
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
        if (bounds.length !== 2) {
            return null;
        }
        const startText = bounds[0];
        const endText = bounds[1];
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

    const oldest = Math.min(...ranges.map(([start]) => start));
    const newest = Math.max(...ranges.map(([, end]) => end));
    const ledgerCount = ranges.reduce((sum, [start, end]) => sum + (end - start + 1), 0);
    return { oldest, newest, rangeCount: ranges.length, ledgerCount };
}
