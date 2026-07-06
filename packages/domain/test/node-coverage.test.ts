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

describe('decideNodeCoverage', () => {
    it('inserts the first epoch with the full span when the first sighting is direct', () => {
        const d = decideNodeCoverage(undefined, coverage());
        expect(d).toEqual({
            kind: 'insert',
            epoch: { oldestLedger: 100, ledgerRanges: 1, newestLedger: 200, ledgerCount: 101 },
        });
    });

    it('inserts a first epoch with an unknown span for a second-hand first sighting (liveness only)', () => {
        // A stale lister must not get to establish the authoritative span, only newest/count (liveness).
        const d = decideNodeCoverage(undefined, coverage({ direct: false, oldestLedger: 1000, ledgerRanges: 1 }));
        expect(d).toEqual({
            kind: 'insert',
            epoch: { oldestLedger: null, ledgerRanges: null, newestLedger: 200, ledgerCount: 101 },
        });
    });

    it('fills a second-hand-established (unknown) span on the first direct reading, not as a prune', () => {
        // Regression: a listed-only first sighting leaves the span null, so the first direct reading
        // fills it in place instead of opening a spurious prune epoch.
        const current: NodeCoverageCurrent = {
            oldestLedger: null,
            ledgerRanges: null,
            newestLedger: 200,
            ledgerCount: 101,
        };
        const d = decideNodeCoverage(
            current,
            coverage({ oldestLedger: 32570, ledgerRanges: 1, newestLedger: 240, ledgerCount: 141 }),
        );
        expect(d).toEqual({
            kind: 'update',
            patch: { newestLedger: 240, ledgerCount: 141, oldestLedger: 32570, ledgerRanges: 1 },
        });
    });

    it('updates in place when oldest and ranges are unchanged, advancing newest/count', () => {
        const current: NodeCoverageCurrent = {
            oldestLedger: 100,
            ledgerRanges: 1,
            newestLedger: 200,
            ledgerCount: 101,
        };
        const d = decideNodeCoverage(current, coverage({ newestLedger: 240, ledgerCount: 141 }));
        expect(d).toEqual({ kind: 'update', patch: { newestLedger: 240, ledgerCount: 141 } });
    });

    it('opens a new prune epoch when oldest advances (pruning)', () => {
        const current: NodeCoverageCurrent = {
            oldestLedger: 100,
            ledgerRanges: 1,
            newestLedger: 200,
            ledgerCount: 101,
        };
        const d = decideNodeCoverage(current, coverage({ oldestLedger: 150, newestLedger: 240, ledgerCount: 91 }));
        expect(d).toEqual({
            kind: 'open-epoch',
            epoch: { oldestLedger: 150, ledgerRanges: 1, newestLedger: 240, ledgerCount: 91 },
        });
    });

    it('opens a new prune epoch when the range count changes (gapped coverage)', () => {
        const current: NodeCoverageCurrent = {
            oldestLedger: 100,
            ledgerRanges: 1,
            newestLedger: 200,
            ledgerCount: 101,
        };
        const d = decideNodeCoverage(current, coverage({ ledgerRanges: 2 }));
        expect(d.kind).toBe('open-epoch');
    });

    it('never opens a prune epoch from a second-hand listing, only refreshes liveness', () => {
        const current: NodeCoverageCurrent = {
            oldestLedger: 100,
            ledgerRanges: 1,
            newestLedger: 200,
            ledgerCount: 101,
        };
        const d = decideNodeCoverage(
            current,
            coverage({ direct: false, oldestLedger: 150, newestLedger: 240, ledgerCount: 91 }),
        );
        // oldest/ranges are NOT in the patch (untouched), only newest advances.
        expect(d).toEqual({ kind: 'update', patch: { newestLedger: 240, ledgerCount: 91 } });
    });

    it('fills previously-unknown coverage in place rather than counting it as a prune', () => {
        const current: NodeCoverageCurrent = {
            oldestLedger: null,
            ledgerRanges: null,
            newestLedger: 200,
            ledgerCount: null,
        };
        const d = decideNodeCoverage(
            current,
            coverage({ oldestLedger: 100, ledgerRanges: 1, newestLedger: 240, ledgerCount: 141 }),
        );
        expect(d).toEqual({
            kind: 'update',
            patch: { newestLedger: 240, ledgerCount: 141, oldestLedger: 100, ledgerRanges: 1 },
        });
    });

    it('does not move newest backward when a stale observation reports an older newest', () => {
        const current: NodeCoverageCurrent = {
            oldestLedger: 100,
            ledgerRanges: 1,
            newestLedger: 200,
            ledgerCount: 101,
        };
        const d = decideNodeCoverage(current, coverage({ newestLedger: 150, ledgerCount: 51 }));
        expect(d).toEqual({ kind: 'update', patch: { newestLedger: 200, ledgerCount: 101 } });
    });

    it('opens a prune epoch from the direct observation span as-is, taking its newest/count without the forward-only guard', () => {
        // Forward-only is a within-epoch rule. Opening a prune epoch is the deliberate exemption: a
        // fresh epoch takes the direct observation's whole span (newest and count included) as
        // authoritative, because only a direct reading reaches this branch and the node itself just
        // reported its own prune state. Routing newest/count through advanceCoverage would be wrong: its
        // non-advancing arm would pair the superseded epoch's newest/count with the new epoch's
        // oldest/ranges, an internally inconsistent row. So a prune whose newest is older than the
        // current row opens an epoch whose newest and count are that observed (older) span, not the
        // prior liveness values. Pinned so a regression that reintroduces the guard here fails loudly.
        const current: NodeCoverageCurrent = {
            oldestLedger: 100,
            ledgerRanges: 1,
            newestLedger: 200,
            ledgerCount: 101,
        };
        const d = decideNodeCoverage(
            current,
            coverage({ oldestLedger: 150, newestLedger: 150, ledgerCount: 51 }),
        );
        expect(d).toEqual({
            kind: 'open-epoch',
            epoch: { oldestLedger: 150, ledgerRanges: 1, newestLedger: 150, ledgerCount: 51 },
        });
    });
});
