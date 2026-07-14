import { describe, expect, it } from '@jest/globals';
import { decideNodeCoverage, type NodeCoverageObservation, type NodeCoverageCurrent } from '../src/index.ts';

const key = 'N1' as NodeCoverageObservation['nodePublicKey'];
const at = new Date('2026-06-01T00:00:00.000Z');

function coverage(over: Partial<NodeCoverageObservation> = {}): NodeCoverageObservation {
    return {
        nodePublicKey: key,
        observedAt: at,
        direct: true,
        oldestLedger: 100,
        newestLedger: 200,
        ledgerRanges: 1,
        ledgerCount: 101,
        ...over,
    };
}

const current = (ledgerCount: number | null): NodeCoverageCurrent => ({ ledgerCount });

describe('decideNodeCoverage', () => {
    it('applies the first direct parsed observation with no prune (no current row)', () => {
        const d = decideNodeCoverage(undefined, coverage());
        expect(d).toEqual({
            kind: 'apply',
            state: { oldestLedger: 100, ledgerRanges: 1, newestLedger: 200, ledgerCount: 101, lastObservedAt: at },
            prune: null,
        });
    });

    it('emits one prune event on a direct count decrease (100 -> 80)', () => {
        const d = decideNodeCoverage(current(100), coverage({ oldestLedger: 121, ledgerCount: 80 }));
        expect(d).toEqual({
            kind: 'apply',
            state: { oldestLedger: 121, ledgerRanges: 1, newestLedger: 200, ledgerCount: 80, lastObservedAt: at },
            prune: { observedAt: at, previousLedgerCount: 100, newLedgerCount: 80, oldestLedger: 121 },
        });
    });

    it('emits no prune on a count increase, updating current state only', () => {
        const d = decideNodeCoverage(current(80), coverage({ ledgerCount: 101 }));
        expect(d).toMatchObject({ kind: 'apply', prune: null });
    });

    it('emits no prune on an equal count', () => {
        const d = decideNodeCoverage(current(101), coverage({ ledgerCount: 101 }));
        expect(d).toMatchObject({ kind: 'apply', prune: null });
    });

    it('emits no prune when the previous count is unknown (first current row)', () => {
        expect(decideNodeCoverage(undefined, coverage({ ledgerCount: 80 }))).toMatchObject({ prune: null });
        expect(decideNodeCoverage(current(null), coverage({ ledgerCount: 80 }))).toMatchObject({ prune: null });
    });

    it('emits no prune when the new count is missing: the direct observation carries no parsed coverage', () => {
        // A direct reading without complete_ledgers evidence (all coverage fields null) skips: the whole
        // current row, including last_observed_at, is left untouched, and there is no prune.
        const d = decideNodeCoverage(
            current(100),
            coverage({ oldestLedger: null, newestLedger: null, ledgerRanges: null, ledgerCount: null }),
        );
        expect(d).toEqual({ kind: 'skip' });
    });

    it('skips every second-hand observation, leaving current state and last_observed_at untouched', () => {
        // Even a second-hand listing that appears to show far fewer ledgers must not touch coverage.
        const d = decideNodeCoverage(current(100), coverage({ direct: false, oldestLedger: 190, ledgerCount: 11 }));
        expect(d).toEqual({ kind: 'skip' });
    });

    it('emits no prune on an oldest-ledger change alone when the count did not decrease', () => {
        const d = decideNodeCoverage(current(101), coverage({ oldestLedger: 150, ledgerCount: 101 }));
        expect(d).toMatchObject({ kind: 'apply', prune: null });
        expect((d as { state: { oldestLedger: number } }).state.oldestLedger).toBe(150);
    });

    it('emits no prune on a range-count change alone when the ledger count did not decrease', () => {
        const d = decideNodeCoverage(current(101), coverage({ ledgerRanges: 2, ledgerCount: 101 }));
        expect(d).toMatchObject({ kind: 'apply', prune: null });
        expect((d as { state: { ledgerRanges: number } }).state.ledgerRanges).toBe(2);
    });

    it('skips a direct observation missing only the oldest span (partial coverage is not parsed coverage)', () => {
        const d = decideNodeCoverage(current(100), coverage({ oldestLedger: null, ledgerCount: 80 }));
        expect(d).toEqual({ kind: 'skip' });
    });

    it('takes the observed span as-is even when newest moved backward (snapshot, not high-water)', () => {
        // Only a direct reading reaches the apply branch, so the node itself just reported this span;
        // there is no forward-only guard on current coverage.
        const d = decideNodeCoverage(current(101), coverage({ oldestLedger: 150, newestLedger: 180, ledgerCount: 31 }));
        expect(d).toEqual({
            kind: 'apply',
            state: { oldestLedger: 150, ledgerRanges: 1, newestLedger: 180, ledgerCount: 31, lastObservedAt: at },
            prune: { observedAt: at, previousLedgerCount: 101, newLedgerCount: 31, oldestLedger: 150 },
        });
    });
});
