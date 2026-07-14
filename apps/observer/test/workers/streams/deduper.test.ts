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

    it('forgets ledgers that fall behind the window as the agreed ledger index advances', () => {
        const deduper = createValidationDeduper();
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 300)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(300) }), 300)).toBe(true);

        // An agreed index of 357 prunes below 101: ledger 100 leaves the window, 300 stays in it.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(357) }), 357)).toBe(true);

        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 357)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(300) }), 357)).toBe(false);
    });

    it('prunes only once the agreed ledger index genuinely advances past the window', () => {
        const deduper = createValidationDeduper();
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 100)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 100)).toBe(false);

        // The agreed index moving to 300 keeps ledger 100 inside the 256-ledger window: still deduped.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 300)).toBe(false);

        // The agreed index moving to 400 prunes below 144: the memory of ledger 100 is genuinely forgotten.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(400) }), 400)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 400)).toBe(true);
    });

    it('suppresses pre-quorum relays while startup, then releases the claim on the first agreed index', () => {
        const deduper = createValidationDeduper();

        // The first pre-quorum copy claims the key. Relayed copies stay suppressed so they never re-pay the
        // downstream signature verify or re-emit a diagnostic.
        expect(deduper.firstSeen(key(), null)).toBe(true);
        expect(deduper.firstSeen(key(), null)).toBe(false);
        expect(deduper.firstSeen(key(), null)).toBe(false);

        // The first quorum-agreed index clears the startup-phase claims before checking the incoming key,
        // so the identical validation is admitted again once a quorum exists.
        expect(deduper.firstSeen(key(), 100)).toBe(true);
        // Normal post-quorum dedup resumes immediately: a further copy is suppressed again.
        expect(deduper.firstSeen(key(), 100)).toBe(false);
    });

    it('clears the startup set only once, leaving later post-quorum entries intact', () => {
        const deduper = createValidationDeduper();

        // A startup claim on ledger 100.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), null)).toBe(true);

        // First agreed index clears the startup set, then admits a post-quorum entry on ledger 200.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(200) }), 200)).toBe(true);

        // A second non-null call must NOT clear again: the post-quorum entry on 200 is still remembered.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(200) }), 200)).toBe(false);
        // And the startup entry on 100 was released, so it is admitted fresh after quorum.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 200)).toBe(true);
    });

    it('a null agreed ledger index never prunes', () => {
        const deduper = createValidationDeduper();
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), null)).toBe(true);

        // Even an absurd far-future key cannot advance the prune while the agreed index is null.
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
        // furthest-first, never the honest near-agreed-index one inside the protected window: ledger 100
        // stays deduped rather than being wiped as the lowest index the way the old cap would have done.
        for (let i = 0; i < 1200; i++) {
            deduper.firstSeen(key({ ledgerIndex: ledgerIndex(1000 + i) }), 100);
        }
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(100) }), 100)).toBe(false);
    });

    it('over the cap evicts entries furthest above the agreed index first and never the protected window', () => {
        const deduper = createValidationDeduper();
        const agreedIndex = 100_000;

        // Honest entries inside the protected window around the agreed index.
        for (let i = 0; i < 5; i++) {
            expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(agreedIndex - i) }), agreedIndex)).toBe(true);
        }

        // A far-future flood well past the agreed index + slack blows through the hard cap. Each is evicted
        // furthest-first, so the honest near-agreed-index entries are never touched.
        for (let i = 0; i < 1100; i++) {
            deduper.firstSeen(key({ ledgerIndex: ledgerIndex(agreedIndex + 1000 + i) }), agreedIndex);
        }

        // The honest window entries still dedup: their memory survived the flood.
        for (let i = 0; i < 5; i++) {
            expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(agreedIndex - i) }), agreedIndex)).toBe(false);
        }
    });

    it('does not let the just-inserted lowest ledger evict itself when the agreed index is null', () => {
        const deduper = createValidationDeduper();

        // Fill exactly to the 1024-ledger cap with a high, contiguous band of indexes.
        for (let i = 0; i < 1024; i++) {
            deduper.firstSeen(key({ ledgerIndex: ledgerIndex(1000 + i) }), null);
        }

        // The incoming index 500 is lower than every tracked one, so lowest-first eviction would pick it.
        // With self-exclusion it stays, and a second copy is deduped: its memory survived.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(500) }), null)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(500) }), null)).toBe(false);

        // Some other entry was evicted in its place: the previous lowest tracked index (1000) is gone,
        // so re-inserting it returns true again, proving it was the victim rather than the new entry.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(1000) }), null)).toBe(true);
    });

    it('does not let the just-inserted furthest-above-window ledger evict itself with a non-null agreed index', () => {
        const deduper = createValidationDeduper();
        const agreedIndex = 100_000;

        // Fill to the cap with a band well above the protected window [agreed - 256, agreed + slack].
        for (let i = 0; i < 1024; i++) {
            deduper.firstSeen(key({ ledgerIndex: ledgerIndex(200_000 + i) }), agreedIndex);
        }

        // The incoming index is furthest above the window, so aboveWindow eviction would pick it first.
        // With self-exclusion it stays tracked and a second copy is deduped.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(300_000) }), agreedIndex)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(300_000) }), agreedIndex)).toBe(false);
    });

    it('falls back to lowest-first eviction over the cap when the agreed index is null', () => {
        const deduper = createValidationDeduper();

        // With a null agreed index there is no protected window, so the cap degrades to evicting the
        // lowest indexes.
        for (let i = 0; i < 1100; i++) {
            deduper.firstSeen(key({ ledgerIndex: ledgerIndex(1000 + i) }), null);
        }

        // The lowest index was forgotten, while a recent high index stays tracked.
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(1000) }), null)).toBe(true);
        expect(deduper.firstSeen(key({ ledgerIndex: ledgerIndex(2099) }), null)).toBe(false);
    });
});
