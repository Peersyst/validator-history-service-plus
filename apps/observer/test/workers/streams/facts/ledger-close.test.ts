import { describe, expect, it } from '@jest/globals';
import { capturedLedgerClosed, convertLedger } from './support.ts';

describe('stream ledger close conversion', () => {
    it('converts a captured ledger close, ignoring fee and reserve fields', () => {
        const { result } = convertLedger(capturedLedgerClosed);

        expect(result).toMatchObject({
            kind: 'close',
            close: {
                ledgerIndex: 105308231,
                closeTime: new Date('2026-07-01T20:46:11.000Z'),
                ledgerHash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
                txnCount: 31,
                // `ledgerClosed` carries no parent hash, so a live close is normalized with a null parent.
            },
        });
        if (result.kind !== 'close') throw new Error('expected a normalized ledger close');
        expect('firstCorroboratedAt' in result.close).toBe(false);
        expect('feeBase' in result.close).toBe(false);
        expect('reserveBase' in result.close).toBe(false);
    });
});
