import { describe, expect, it } from '@jest/globals';
import { parseLedgerHash, parseLedgerIndex, Result, type LedgerIndex, type NodePublicKey } from '@vhs-plus/domain';
import {
    createLedgerQuorum,
    type LedgerQuorum,
    type LedgerReport,
} from '../../../src/workers/streams/ledger-quorum.ts';

function node(value: string): NodePublicKey {
    return value as NodePublicKey;
}

function index(value: number): LedgerIndex {
    const parsed = parseLedgerIndex(value);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function report(ledgerIndex: number, ledgerHash = 'A'.repeat(64), observedAt = new Date('2026-07-01T00:00:00.000Z')) {
    const parsedHash = parseLedgerHash(ledgerHash);
    if (Result.isError(parsedHash)) {
        throw parsedHash.error;
    }
    return {
        ledgerIndex: index(ledgerIndex),
        ledgerHash: parsedHash.value,
        closeTime: new Date('2026-07-01T00:00:00.000Z'),
        txnCount: 1,
        observedAt,
    };
}

function reportsCorroboration(quorum: LedgerQuorum, reportingNode: NodePublicKey, ledgerReport: LedgerReport): boolean {
    return quorum.report(reportingNode, ledgerReport).kind === 'corroborated';
}

describe('ledger quorum', () => {
    describe('quorum math', () => {
        it('lets one source advance the index but requires a second source to confirm the hash', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });

            const first = reportsCorroboration(quorum, node('N1'), report(100));

            expect(quorum.agreedLedgerIndex()).toBe(100);
            expect(first).toBe(false);

            const second = reportsCorroboration(quorum, node('N2'), report(100));
            expect(second).toBe(true);
        });

        it('lets one source confirm the hash and clock when the minimum is one source', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024, minCorroboratingSources: 1 });

            expect(reportsCorroboration(quorum, node('N1'), report(100))).toBe(true);
            expect(quorum.clockSafeAgreedLedgerIndex()).toBe(100);
        });

        it('counts at most one vote per node and ledger index', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });

            expect(reportsCorroboration(quorum, node('N1'), report(100))).toBe(false);
            expect(reportsCorroboration(quorum, node('N1'), report(100))).toBe(false);
            expect(reportsCorroboration(quorum, node('N2'), report(100))).toBe(true);
            expect(reportsCorroboration(quorum, node('N2'), report(100))).toBe(false);
        });

        it('does not combine matching hashes with different retained metadata', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });
            const first = report(100);
            const second = { ...report(100), txnCount: 2 };

            expect(reportsCorroboration(quorum, node('N1'), first)).toBe(false);
            expect(reportsCorroboration(quorum, node('N2'), second)).toBe(false);
            expect(reportsCorroboration(quorum, node('N3'), first)).toBe(true);
        });

        it('replaces a node vote when that node changes hash at the same index', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });
            const hashA = 'A'.repeat(64);
            const hashB = 'B'.repeat(64);

            expect(reportsCorroboration(quorum, node('N1'), report(100, hashA))).toBe(false);
            expect(reportsCorroboration(quorum, node('N1'), report(100, hashB))).toBe(false);
            expect(reportsCorroboration(quorum, node('N2'), report(100, hashA))).toBe(false);
            expect(reportsCorroboration(quorum, node('N2'), report(100, hashB))).toBe(true);
        });

        it('confirms each distinct branch once when independent sources reach quorum', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });
            const hashA = 'A'.repeat(64);
            const hashB = 'B'.repeat(64);

            expect(reportsCorroboration(quorum, node('N1'), report(100, hashA))).toBe(false);
            expect(reportsCorroboration(quorum, node('N2'), report(100, hashA))).toBe(true);
            expect(reportsCorroboration(quorum, node('N3'), report(100, hashB))).toBe(false);
            expect(reportsCorroboration(quorum, node('N4'), report(100, hashB))).toBe(true);
            expect(reportsCorroboration(quorum, node('N4'), report(100, hashB))).toBe(false);
        });

        it('re-arms only the rejected branch transition while retaining its source votes', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });
            const branchA = report(100, 'A'.repeat(64));
            const branchB = report(100, 'B'.repeat(64));

            expect(reportsCorroboration(quorum, node('N1'), branchA)).toBe(false);
            const branchAOutcome = quorum.report(node('N2'), branchA);
            expect(branchAOutcome.kind).toBe('corroborated');
            if (branchAOutcome.kind !== 'corroborated') {
                throw new Error('expected branch A corroboration');
            }
            expect(reportsCorroboration(quorum, node('N3'), branchB)).toBe(false);
            expect(reportsCorroboration(quorum, node('N4'), branchB)).toBe(true);

            branchAOutcome.retryCorroboration();
            const laterBranchA = report(100, 'A'.repeat(64), new Date('2026-07-01T00:00:05.000Z'));

            const retryOutcome = quorum.report(node('N2'), laterBranchA);
            expect(retryOutcome.kind).toBe('corroborated');
            if (retryOutcome.kind !== 'corroborated') {
                throw new Error('expected branch A retry corroboration');
            }
            expect(retryOutcome.firstCorroboratedAt).toEqual(branchA.observedAt);
            expect(reportsCorroboration(quorum, node('N4'), branchB)).toBe(false);
            expect(reportsCorroboration(quorum, node('N2'), laterBranchA)).toBe(false);
        });

        it('scales hash confirmation to ten percent of active reporters', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });
            const targetHash = 'F'.repeat(64);

            for (let i = 1; i <= 27; i++) {
                const uniqueHash = i.toString(16).toUpperCase().padStart(64, '0');
                expect(reportsCorroboration(quorum, node(`N${i}`), report(100, uniqueHash))).toBe(false);
            }
            expect(reportsCorroboration(quorum, node('N28'), report(100, targetHash))).toBe(false);
            expect(reportsCorroboration(quorum, node('N29'), report(100, targetHash))).toBe(false);
            expect(reportsCorroboration(quorum, node('N30'), report(100, targetHash))).toBe(true);
        });

        it('takes the second highest with eleven reporters (k = 2)', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });

            // Eleven distinct reporters => k = max(2, ceil(11 * 0.1)) = 2, so the agreed index is the 2nd highest.
            for (let i = 1; i <= 11; i++) {
                reportsCorroboration(quorum, node(`N${i}`), report(100 + i));
            }

            expect(quorum.agreedLedgerIndex()).toBe(110);
        });

        it('grows the threshold with the active set (k = 3 at thirty reporters)', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });

            // Thirty reporters => k = max(2, ceil(30 * 0.1)) = 3, so the agreed index is the 3rd highest index.
            for (let i = 1; i <= 30; i++) {
                reportsCorroboration(quorum, node(`N${i}`), report(i));
            }

            expect(quorum.agreedLedgerIndex()).toBe(28);
        });

        it('a lone far-future report is never the agreed ledger index', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });

            reportsCorroboration(quorum, node('H1'), report(100));
            reportsCorroboration(quorum, node('H2'), report(100));
            reportsCorroboration(quorum, node('LIAR'), report(10_000_000));

            // Three reporters => k = 2. A single far value is only the highest, never the second, so the
            // agreed index stays at the honest value.
            expect(quorum.agreedLedgerIndex()).toBe(100);
        });
    });

    describe('clockSafeAgreedLedgerIndex', () => {
        it('waits for two current reports before exposing an index to monotonic clocks', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });

            reportsCorroboration(quorum, node('N1'), report(10_000_000));
            expect(quorum.agreedLedgerIndex()).toBe(10_000_000);
            expect(quorum.clockSafeAgreedLedgerIndex()).toBeNull();

            reportsCorroboration(quorum, node('N2'), report(100));
            expect(quorum.agreedLedgerIndex()).toBe(100);
            expect(quorum.clockSafeAgreedLedgerIndex()).toBe(100);
        });

        it('returns null after eviction leaves fewer than two current reports', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });

            reportsCorroboration(quorum, node('N1'), report(100));
            reportsCorroboration(quorum, node('N2'), report(100));
            expect(quorum.clockSafeAgreedLedgerIndex()).toBe(100);

            quorum.evict(node('N2'));

            expect(quorum.agreedLedgerIndex()).toBe(100);
            expect(quorum.clockSafeAgreedLedgerIndex()).toBeNull();
        });
    });

    describe('agreed-index stability on eviction', () => {
        it('keeps the last agreed index when eviction empties the map', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });
            reportsCorroboration(quorum, node('N1'), report(100));

            quorum.evict(node('N1'));

            // An empty map leaves the last agreed index until the next report recomputes it.
            expect(quorum.agreedLedgerIndex()).toBe(100);
        });

        it('removes an evicted node vote from pending hash quorum', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });

            expect(reportsCorroboration(quorum, node('N1'), report(100))).toBe(false);
            quorum.evict(node('N1'));
            expect(reportsCorroboration(quorum, node('N2'), report(100))).toBe(false);
            expect(reportsCorroboration(quorum, node('N3'), report(100))).toBe(true);
        });
    });

    describe('clear', () => {
        it('resets the agreed index and the far-future transition state', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });
            reportsCorroboration(quorum, node('H1'), report(100));
            expect(reportsCorroboration(quorum, node('H2'), report(100))).toBe(true);
            // Arm and consume the transition: the first far-future report warns, the repeat stays quiet.
            expect(quorum.shouldWarnFarFuture(node('LIAR'), index(10_000))).toBe(true);
            reportsCorroboration(quorum, node('LIAR'), report(10_000));
            expect(quorum.shouldWarnFarFuture(node('LIAR'), index(10_000))).toBe(false);

            quorum.clear();

            expect(quorum.agreedLedgerIndex()).toBeNull();
            // With the transition state cleared the same node's far-future report warns again on a fresh agreed index.
            reportsCorroboration(quorum, node('H1'), report(100));
            expect(reportsCorroboration(quorum, node('H2'), report(100))).toBe(true);
            expect(quorum.shouldWarnFarFuture(node('LIAR'), index(10_000))).toBe(true);
        });
    });

    describe('bounded hash window', () => {
        it('does not confirm branches below the hot window', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 2 });
            const highHash = 'C'.repeat(64);
            const oldHash = 'D'.repeat(64);

            reportsCorroboration(quorum, node('H1'), report(100, highHash));
            expect(reportsCorroboration(quorum, node('H2'), report(100, highHash))).toBe(true);

            expect(reportsCorroboration(quorum, node('N1'), report(97, oldHash))).toBe(false);
            expect(reportsCorroboration(quorum, node('N2'), report(97, oldHash))).toBe(false);
            expect(quorum.agreedLedgerIndex()).toBe(100);

            expect(reportsCorroboration(quorum, node('N1'), report(98, oldHash))).toBe(false);
            expect(reportsCorroboration(quorum, node('N2'), report(98, oldHash))).toBe(true);
        });
    });

    describe('admitValidation', () => {
        it('gates on the exact hot-window bounds around the agreed index', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });
            expect(quorum.admitValidation(index(100))).toBe('no_agreed_ledger_index');

            reportsCorroboration(quorum, node('N1'), report(2000));

            // Lower bound is agreed - hotWindow. Upper bound is agreed + 16 (the ahead slack).
            expect(quorum.admitValidation(index(2000 - 1024))).toBe('admitted');
            expect(quorum.admitValidation(index(2000 - 1024 - 1))).toBe('outside_hot_window');
            expect(quorum.admitValidation(index(2000 + 16))).toBe('admitted');
            expect(quorum.admitValidation(index(2000 + 17))).toBe('outside_hot_window');
        });
    });

    describe('shouldWarnFarFuture', () => {
        it('fires once on the transition and re-arms only after the node recovers', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });
            // Two honest reporters hold the agreed index so the liar's report never moves it.
            reportsCorroboration(quorum, node('H1'), report(100));
            reportsCorroboration(quorum, node('H2'), report(100));

            // No agreed index is exceeded within the gap, so an honest near-agreed-index report never warns.
            expect(quorum.shouldWarnFarFuture(node('H1'), index(100 + 1024))).toBe(false);

            // First far-future report from the liar transitions into far-future territory: warn.
            expect(quorum.shouldWarnFarFuture(node('LIAR'), index(100 + 1025))).toBe(true);
            reportsCorroboration(quorum, node('LIAR'), report(100 + 1025));

            // The liar repeats the same lie: still far-future last time, so it stays quiet.
            expect(quorum.shouldWarnFarFuture(node('LIAR'), index(100 + 1025))).toBe(false);
            reportsCorroboration(quorum, node('LIAR'), report(100 + 1025));

            // The liar recovers back to the honest agreed index: the transition re-arms.
            reportsCorroboration(quorum, node('LIAR'), report(100));
            expect(quorum.shouldWarnFarFuture(node('LIAR'), index(100 + 1025))).toBe(true);
        });

        it('never warns before an agreed index is formed', () => {
            const quorum = createLedgerQuorum({ hotWindowLedgers: 1024 });

            expect(quorum.shouldWarnFarFuture(node('N1'), index(10_000_000))).toBe(false);
        });
    });
});
