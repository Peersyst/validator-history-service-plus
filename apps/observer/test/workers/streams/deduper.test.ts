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

        expect(deduper.firstSeen(key(), 100)).toBe(true);
        expect(deduper.firstSeen(key(), 100)).toBe(false);
    });

    it('accepts a later full validation after an earlier partial one', () => {
        const deduper = createValidationDeduper();

        expect(deduper.firstSeen(key({ status: 'partial' }), 100)).toBe(true);
        expect(deduper.firstSeen(key({ status: 'full' }), 100)).toBe(true);
        // But a second full stays suppressed.
        expect(deduper.firstSeen(key({ status: 'full' }), 100)).toBe(false);
    });

    it('tracks distinct validators, ledgers, and hashes independently', () => {
        const deduper = createValidationDeduper();

        expect(deduper.firstSeen(key(), 100)).toBe(true);
        expect(deduper.firstSeen(key({ validationPublicKey: 'n9K2' as ValidatorSigningPublicKey }), 100)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(101) }), 100)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerHash: 'B'.repeat(64) as LedgerHash }), 100)).toBe(true);
    });

    it('forgets ledgers that fall behind the window as the corroborated tip advances', () => {
        const deduper = createValidationDeduper();
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 300)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(300) }), 300)).toBe(true);

        // A tip of 357 prunes below 101: ledger 100 leaves the window, 300 stays in it.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(357) }), 357)).toBe(true);

        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 357)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(300) }), 357)).toBe(false);
    });

    it('prunes only once the corroborated tip genuinely advances past the window', () => {
        const deduper = createValidationDeduper();
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 100)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 100)).toBe(false);

        // The tip moving to 300 keeps ledger 100 inside the 256-ledger window: still deduped.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 300)).toBe(false);

        // The tip moving to 400 prunes below 144: the memory of ledger 100 is genuinely forgotten.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(400) }), 400)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 400)).toBe(true);
    });

    it('a null corroborated tip never prunes', () => {
        const deduper = createValidationDeduper();
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), null)).toBe(true);

        // Even an absurd far-future key cannot advance the prune while the tip is null.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(Number.MAX_SAFE_INTEGER - 1) }), null)).toBe(true);

        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), null)).toBe(false);
    });

    it('a bogus far-future key cannot wipe honest dedup memory, and the hard cap still bounds it', () => {
        const deduper = createValidationDeduper();
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 100)).toBe(true);

        // The junk index no longer drives the prune: the honest entry survives and stays deduped.
        deduper.firstSeen(key({ ledgerIndex: ledgerIndex(Number.MAX_SAFE_INTEGER - 1) }), 100);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 100)).toBe(false);

        // Filling the tracked-ledger cap evicts the oldest indexes instead of growing forever.
        for (let i = 0; i < 1200; i++) {
            deduper.firstSeen(key({ ledgerIndex: ledgerIndex(1000 + i) }), 100);
        }
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 100)).toBe(true);
    });
});
