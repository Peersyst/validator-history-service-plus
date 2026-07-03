import { describe, expect, it } from '@jest/globals';
import type { LedgerHash, LedgerIndex, ValidatorSigningPublicKey } from '@vhs-plus/domain';
import { createValidationDeduper, type ValidationDedupKey } from '../../../src/workers/streams/deduper.ts';

function ledgerIndex(value: number): LedgerIndex {
    return value as LedgerIndex;
}

function key(over: Partial<ValidationDedupKey> = {}): ValidationDedupKey {
    return {
        validationPublicKey: 'n9K1' as ValidatorSigningPublicKey,
        ledgerIndex: ledgerIndex(100),
        ledgerHash: 'A'.repeat(64) as LedgerHash,
        status: 'full',
        ...over,
    };
}

describe('validation deduper', () => {
    it('suppresses an exact duplicate validation after the first arrival', () => {
        const deduper = createValidationDeduper();

        expect(deduper.firstSeen(key())).toBe(true);
        expect(deduper.firstSeen(key())).toBe(false);
    });

    it('accepts a later full validation after an earlier partial one', () => {
        const deduper = createValidationDeduper();

        expect(deduper.firstSeen(key({ status: 'partial' }))).toBe(true);
        expect(deduper.firstSeen(key({ status: 'full' }))).toBe(true);
        // But a second full stays suppressed.
        expect(deduper.firstSeen(key({ status: 'full' }))).toBe(false);
    });

    it('tracks distinct validators, ledgers, and hashes independently', () => {
        const deduper = createValidationDeduper();

        expect(deduper.firstSeen(key())).toBe(true);
        expect(deduper.firstSeen(key({ validationPublicKey: 'n9K2' as ValidatorSigningPublicKey }))).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(101) }))).toBe(true);
        expect(deduper.firstSeen(key({ ledgerHash: 'B'.repeat(64) as LedgerHash }))).toBe(true);
    });

    it('forgets ledgers that fall behind the window as newer validations arrive', () => {
        const deduper = createValidationDeduper();
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }))).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(300) }))).toBe(true);

        // Index 357 advances the watermark to 101: ledger 100 leaves the window, 300 stays in it.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(357) }))).toBe(true);

        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }))).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(300) }))).toBe(false);
    });

    it('stays bounded even when a bogus far-future index poisons the prune watermark', () => {
        const deduper = createValidationDeduper();
        // One malicious message advances the monotonic watermark so far that pruning never fires again.
        deduper.firstSeen(key({ ledgerIndex: ledgerIndex(Number.MAX_SAFE_INTEGER - 1) }));

        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }))).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }))).toBe(false); // dedup still works

        // Filling the tracked-ledger cap evicts the oldest indexes instead of growing forever.
        for (let i = 0; i < 1200; i++) {
            deduper.firstSeen(key({ ledgerIndex: ledgerIndex(1000 + i) }));
        }
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }))).toBe(true);
    });
});
