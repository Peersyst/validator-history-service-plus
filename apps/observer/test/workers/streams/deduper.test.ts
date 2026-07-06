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

        // Flooding past the tracked-ledger cap with far-future indexes evicts those far-future entries
        // furthest-first, never the honest near-tip one inside the protected window: ledger 100 stays
        // deduped rather than being wiped as the lowest index the way the old cap would have done.
        for (let i = 0; i < 1200; i++) {
            deduper.firstSeen(key({ ledgerIndex: ledgerIndex(1000 + i) }), 100);
        }
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 100)).toBe(false);
    });

    it('over the cap evicts entries furthest above the tip first and never the protected window', () => {
        const deduper = createValidationDeduper();
        const tip = 100_000;

        // Honest entries inside the protected window around the tip.
        for (let i = 0; i < 5; i++) {
            expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(tip - i) }), tip)).toBe(true);
        }

        // A far-future flood well past tip + slack blows through the hard cap. Each is evicted
        // furthest-first, so the honest near-tip entries are never touched.
        for (let i = 0; i < 1100; i++) {
            deduper.firstSeen(key({ ledgerIndex: ledgerIndex(tip + 1000 + i) }), tip);
        }

        // The honest window entries still dedup: their memory survived the flood.
        for (let i = 0; i < 5; i++) {
            expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(tip - i) }), tip)).toBe(false);
        }
    });

    it('falls back to lowest-first eviction over the cap when the tip is null', () => {
        const deduper = createValidationDeduper();

        // With a null tip there is no protected window, so the cap degrades to evicting the lowest indexes.
        for (let i = 0; i < 1100; i++) {
            deduper.firstSeen(key({ ledgerIndex: ledgerIndex(1000 + i) }), null);
        }

        // The lowest index was forgotten, while a recent high index stays tracked.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(1000) }), null)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(2099) }), null)).toBe(false);
    });
});
