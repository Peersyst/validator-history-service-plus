import { describe, expect, it } from '@jest/globals';
import {
    decideAmendmentVoteSets,
    type AmendmentVoteSetCurrent,
    type AmendmentId,
    type AmendmentVoteSetObservation,
    type LedgerIndex,
    type ValidatorMasterPublicKey,
} from '../src/index.ts';

const validatorA = 'VA' as ValidatorMasterPublicKey;
const validatorB = 'VB' as ValidatorMasterPublicKey;
const amendmentA = 'A'.repeat(64) as AmendmentId;
const amendmentB = 'B'.repeat(64) as AmendmentId;
const amendmentC = 'C'.repeat(64) as AmendmentId;

const t0 = new Date('2026-01-01T00:00:00.000Z');
const t1 = new Date('2026-01-02T00:00:00.000Z');
const t2 = new Date('2026-01-03T00:00:00.000Z');

function set(over: Partial<AmendmentVoteSetObservation> = {}): AmendmentVoteSetObservation {
    return {
        validatorMasterKey: validatorA,
        flagLedgerIndex: 256 as LedgerIndex,
        changedAt: t0,
        amendmentIds: [amendmentA],
        ...over,
    };
}

function latest(
    entries: readonly [string, { flagLedgerIndex: number; amendmentIds: readonly AmendmentId[] }][],
): ReadonlyMap<ValidatorMasterPublicKey, AmendmentVoteSetCurrent> {
    return new Map(
        entries.map(([key, value]) => [
            key as ValidatorMasterPublicKey,
            { flagLedgerIndex: value.flagLedgerIndex as LedgerIndex, amendmentIds: value.amendmentIds },
        ]),
    );
}

describe('decideAmendmentVoteSets', () => {
    it('returns an empty decision for an empty batch', () => {
        expect(decideAmendmentVoteSets([], latest([]))).toEqual({ voteSets: [], conflicts: [] });
    });

    it('emits one complete vote set for a first empty set (a vote for nothing is still an observation)', () => {
        const d = decideAmendmentVoteSets([set({ amendmentIds: [] })], latest([]));
        expect(d.voteSets).toEqual([
            { validatorMasterKey: 'VA', flagLedgerIndex: 256, changedAt: t0, amendmentIds: [] },
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('emits one complete vote set for a first non-empty set', () => {
        const d = decideAmendmentVoteSets([set()], latest([]));
        expect(d.voteSets).toEqual([
            { validatorMasterKey: 'VA', flagLedgerIndex: 256, changedAt: t0, amendmentIds: [amendmentA] },
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('emits a repeated empty vote set at a strictly newer flag ledger', () => {
        const d = decideAmendmentVoteSets(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, amendmentIds: [] })],
            latest([['VA', { flagLedgerIndex: 256, amendmentIds: [] }]]),
        );
        expect(d).toEqual({
            voteSets: [{ validatorMasterKey: 'VA', flagLedgerIndex: 512, changedAt: t1, amendmentIds: [] }],
            conflicts: [],
        });
    });

    it('emits a repeated non-empty vote set at a newer flag after canonicalizing order and duplicates', () => {
        // The persisted latest is {A, B}. The later round is still evidence, while canonicalization
        // keeps its complete yes set deterministic.
        const d = decideAmendmentVoteSets(
            [
                set({
                    flagLedgerIndex: 512 as LedgerIndex,
                    changedAt: t1,
                    amendmentIds: [amendmentB, amendmentA, amendmentA],
                }),
            ],
            latest([['VA', { flagLedgerIndex: 256, amendmentIds: [amendmentA, amendmentB] }]]),
        );
        expect(d).toEqual({
            voteSets: [
                {
                    validatorMasterKey: 'VA',
                    flagLedgerIndex: 512,
                    changedAt: t1,
                    amendmentIds: [amendmentA, amendmentB],
                },
            ],
            conflicts: [],
        });
    });

    it('canonicalizes a first non-empty set: order and duplicates do not change the stored vote set', () => {
        const d = decideAmendmentVoteSets(
            [set({ amendmentIds: [amendmentC, amendmentA, amendmentB, amendmentA] })],
            latest([]),
        );
        expect(d.voteSets).toEqual([
            {
                validatorMasterKey: 'VA',
                flagLedgerIndex: 256,
                changedAt: t0,
                amendmentIds: [amendmentA, amendmentB, amendmentC],
            },
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('emits one complete vote set when an amendment is added at a later flag', () => {
        const d = decideAmendmentVoteSets(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, amendmentIds: [amendmentA, amendmentB] })],
            latest([['VA', { flagLedgerIndex: 256, amendmentIds: [amendmentA] }]]),
        );
        expect(d.voteSets).toEqual([
            {
                validatorMasterKey: 'VA',
                flagLedgerIndex: 512,
                changedAt: t1,
                amendmentIds: [amendmentA, amendmentB],
            },
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('emits one complete vote set when every amendment is removed at a later flag (validator stopped voting)', () => {
        const d = decideAmendmentVoteSets(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, amendmentIds: [] })],
            latest([['VA', { flagLedgerIndex: 256, amendmentIds: [amendmentA] }]]),
        );
        expect(d.voteSets).toEqual([
            { validatorMasterKey: 'VA', flagLedgerIndex: 512, changedAt: t1, amendmentIds: [] },
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('emits one complete vote set when the set is replaced at a later flag', () => {
        const d = decideAmendmentVoteSets(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, amendmentIds: [amendmentB] })],
            latest([['VA', { flagLedgerIndex: 256, amendmentIds: [amendmentA] }]]),
        );
        expect(d.voteSets).toEqual([
            { validatorMasterKey: 'VA', flagLedgerIndex: 512, changedAt: t1, amendmentIds: [amendmentB] },
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('fences out a set strictly older than the latest evidence for a validator', () => {
        const d = decideAmendmentVoteSets(
            [set({ flagLedgerIndex: 256 as LedgerIndex, changedAt: t0, amendmentIds: [amendmentB] })],
            latest([['VA', { flagLedgerIndex: 512, amendmentIds: [amendmentA] }]]),
        );
        expect(d).toEqual({ voteSets: [], conflicts: [] });
    });

    it('does not fence a set at exactly the latest flag ledger (boundary is strictly-less)', () => {
        // Same flag, same set: an exact replay is neither a vote set nor a conflict.
        const replay = decideAmendmentVoteSets(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1 })],
            latest([['VA', { flagLedgerIndex: 512, amendmentIds: [amendmentA] }]]),
        );
        expect(replay).toEqual({ voteSets: [], conflicts: [] });
        // Same flag, different set against persisted evidence: contradictory, first evidence wins.
        const contradiction = decideAmendmentVoteSets(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, amendmentIds: [] })],
            latest([['VA', { flagLedgerIndex: 512, amendmentIds: [amendmentA] }]]),
        );
        expect(contradiction.voteSets).toEqual([]);
        expect(contradiction.conflicts).toEqual([{ validatorMasterKey: 'VA', flagLedgerIndex: 512, changedAt: t1 }]);
    });

    it('folds one batch in flag-ledger order regardless of arrival order (yes, empty, changed)', () => {
        const d = decideAmendmentVoteSets(
            [
                set({ flagLedgerIndex: 768 as LedgerIndex, changedAt: t2, amendmentIds: [amendmentB] }),
                set({ flagLedgerIndex: 256 as LedgerIndex, changedAt: t0, amendmentIds: [amendmentA] }),
                set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, amendmentIds: [] }),
            ],
            latest([]),
        );
        expect(d.voteSets.map((b) => [b.flagLedgerIndex, b.amendmentIds])).toEqual([
            [256, [amendmentA]],
            [512, []],
            [768, [amendmentB]],
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('reports an in-batch same-flag contradiction, first evidence wins', () => {
        const d = decideAmendmentVoteSets(
            [set({ changedAt: t0 }), set({ changedAt: t1, amendmentIds: [] })],
            latest([]),
        );
        expect(d.voteSets).toEqual([
            { validatorMasterKey: 'VA', flagLedgerIndex: 256, changedAt: t0, amendmentIds: [amendmentA] },
        ]);
        expect(d.conflicts).toEqual([{ validatorMasterKey: 'VA', flagLedgerIndex: 256, changedAt: t1 }]);
    });

    it('collapses an in-batch exact same-flag replay to one write without a conflict', () => {
        const d = decideAmendmentVoteSets([set({ changedAt: t0 }), set({ changedAt: t1 })], latest([]));
        expect(d.voteSets).toHaveLength(1);
        expect(d.conflicts).toEqual([]);
    });

    it('emits identical accepted rounds at two strictly increasing flag ledgers', () => {
        const d = decideAmendmentVoteSets(
            [set({ flagLedgerIndex: 256 as LedgerIndex }), set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1 })],
            latest([]),
        );
        expect(d.voteSets.map((voteSet) => [voteSet.flagLedgerIndex, voteSet.amendmentIds])).toEqual([
            [256, [amendmentA]],
            [512, [amendmentA]],
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('does not flip in-batch memory to a conflicting set, so a later change still emits its vote set', () => {
        // Persisted {A}@512. A changed empty vote set at the same flag 512 contradicts it (conflict, {A}
        // wins), and an empty vote set at the newer flag 768 is genuine new evidence that must still emit:
        // the conflicting empty@512 must not flip in-batch memory to empty, which would fold empty@768
        // into an accepted-set refresh and silently swallow it.
        const d = decideAmendmentVoteSets(
            [
                set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t0, amendmentIds: [] }),
                set({ flagLedgerIndex: 768 as LedgerIndex, changedAt: t1, amendmentIds: [] }),
            ],
            latest([['VA', { flagLedgerIndex: 512, amendmentIds: [amendmentA] }]]),
        );
        expect(d.voteSets).toEqual([
            { validatorMasterKey: 'VA', flagLedgerIndex: 768, changedAt: t1, amendmentIds: [] },
        ]);
        expect(d.conflicts).toEqual([{ validatorMasterKey: 'VA', flagLedgerIndex: 512, changedAt: t0 }]);
    });

    it('keys vote sets per validator, so one validator set never speaks for another', () => {
        const d = decideAmendmentVoteSets(
            [
                set({ amendmentIds: [amendmentA, amendmentB] }),
                set({ validatorMasterKey: validatorB, amendmentIds: [] }),
            ],
            latest([]),
        );
        // Validator B voted for nothing and has no prior vote set: its first vote set is still emitted (an
        // empty header), independently of A.
        expect(d.voteSets).toEqual([
            {
                validatorMasterKey: 'VA',
                flagLedgerIndex: 256,
                changedAt: t0,
                amendmentIds: [amendmentA, amendmentB],
            },
            { validatorMasterKey: 'VB', flagLedgerIndex: 256, changedAt: t0, amendmentIds: [] },
        ]);
        expect(d.conflicts).toEqual([]);
    });
});
