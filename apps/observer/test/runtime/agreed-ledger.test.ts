import { describe, expect, it } from '@jest/globals';
import { createAgreedLedgerState } from '../../src/runtime/agreed-ledger.ts';

const t0 = new Date('2026-07-07T00:00:00.000Z');

function at(ms: number): Date {
    return new Date(t0.getTime() + ms);
}

describe('createAgreedLedgerState', () => {
    it('starts without a current agreed ledger', () => {
        const agreedLedger = createAgreedLedgerState();

        expect(agreedLedger.currentAgreedLedger()).toBeNull();
    });

    it('advances monotonically and does not expose mutable current state', () => {
        const agreedLedger = createAgreedLedgerState();
        const inputObservedAt = new Date(t0);

        agreedLedger.reportAgreedLedger({ ledgerIndex: 300, observedAt: inputObservedAt });
        inputObservedAt.setUTCFullYear(2030);
        const first = agreedLedger.currentAgreedLedger();
        expect(first).toEqual({ ledgerIndex: 300, observedAt: t0 });

        first?.observedAt.setUTCFullYear(2030);
        expect(agreedLedger.currentAgreedLedger()).toEqual({ ledgerIndex: 300, observedAt: t0 });

        agreedLedger.reportAgreedLedger({ ledgerIndex: 299, observedAt: at(1) });
        expect(agreedLedger.currentAgreedLedger()).toEqual({ ledgerIndex: 300, observedAt: t0 });

        agreedLedger.reportAgreedLedger({ ledgerIndex: 300, observedAt: at(2) });
        expect(agreedLedger.currentAgreedLedger()).toEqual({ ledgerIndex: 300, observedAt: t0 });

        agreedLedger.reportAgreedLedger({ ledgerIndex: 301, observedAt: at(3) });
        expect(agreedLedger.currentAgreedLedger()).toEqual({ ledgerIndex: 301, observedAt: at(3) });
    });

    it('clears current agreed ledger state', () => {
        const agreedLedger = createAgreedLedgerState();
        agreedLedger.reportAgreedLedger({ ledgerIndex: 257, observedAt: t0 });

        agreedLedger.clearAgreedLedger();

        expect(agreedLedger.currentAgreedLedger()).toBeNull();
        agreedLedger.reportAgreedLedger({ ledgerIndex: 256, observedAt: at(1000) });
        expect(agreedLedger.currentAgreedLedger()).toEqual({ ledgerIndex: 256, observedAt: at(1000) });
    });
});
