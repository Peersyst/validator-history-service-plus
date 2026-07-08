import { describe, expect, it } from '@jest/globals';
import { createLedgerClock } from '../../src/runtime/ledger-clock.ts';

const t0 = new Date('2026-07-07T00:00:00.000Z');

function at(ms: number): Date {
    return new Date(t0.getTime() + ms);
}

describe('createLedgerClock', () => {
    it('starts without a current agreed ledger', () => {
        const clock = createLedgerClock();

        expect(clock.current()).toBeNull();
    });

    it('advances monotonically and does not expose mutable current state', () => {
        const clock = createLedgerClock();
        const inputObservedAt = new Date(t0);

        clock.reportAgreedLedger({ ledgerIndex: 300, observedAt: inputObservedAt });
        inputObservedAt.setUTCFullYear(2030);
        const first = clock.current();
        expect(first).toEqual({ ledgerIndex: 300, observedAt: t0 });

        first?.observedAt.setUTCFullYear(2030);
        expect(clock.current()).toEqual({ ledgerIndex: 300, observedAt: t0 });

        clock.reportAgreedLedger({ ledgerIndex: 299, observedAt: at(1) });
        expect(clock.current()).toEqual({ ledgerIndex: 300, observedAt: t0 });

        clock.reportAgreedLedger({ ledgerIndex: 300, observedAt: at(2) });
        expect(clock.current()).toEqual({ ledgerIndex: 300, observedAt: t0 });

        clock.reportAgreedLedger({ ledgerIndex: 301, observedAt: at(3) });
        expect(clock.current()).toEqual({ ledgerIndex: 301, observedAt: at(3) });
    });

    it('clears current agreed ledger state', () => {
        const clock = createLedgerClock();
        clock.reportAgreedLedger({ ledgerIndex: 257, observedAt: t0 });

        clock.clear();

        expect(clock.current()).toBeNull();
        clock.reportAgreedLedger({ ledgerIndex: 256, observedAt: at(1000) });
        expect(clock.current()).toEqual({ ledgerIndex: 256, observedAt: at(1000) });
    });
});
