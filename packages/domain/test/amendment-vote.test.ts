import { describe, expect, it } from '@jest/globals';
import {
    decideAmendmentVoteTransitions,
    type AmendmentId,
    type AmendmentVoteCurrent,
    type AmendmentVoteSetObservation,
    type LedgerIndex,
    type ValidatorMasterPublicKey,
} from '../src/index.ts';

const validatorA = 'VA' as ValidatorMasterPublicKey;
const validatorB = 'VB' as ValidatorMasterPublicKey;
const amendmentA = 'A'.repeat(64) as AmendmentId;
const amendmentB = 'B'.repeat(64) as AmendmentId;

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
    entries: readonly [string, string, AmendmentVoteCurrent][],
): ReadonlyMap<string, ReadonlyMap<string, AmendmentVoteCurrent>> {
    const byValidator = new Map<string, Map<string, AmendmentVoteCurrent>>();
    for (const [validatorKey, amendmentId, current] of entries) {
        const votes = byValidator.get(validatorKey) ?? new Map<string, AmendmentVoteCurrent>();
        votes.set(amendmentId, current);
        byValidator.set(validatorKey, votes);
    }
    return byValidator;
}

describe('decideAmendmentVoteTransitions', () => {
    it('returns an empty decision for an empty batch', () => {
        expect(decideAmendmentVoteTransitions([], latest([]))).toEqual({ transitions: [], conflicts: [] });
    });

    it('derives a yes transition from presence when no vote is known yet', () => {
        const d = decideAmendmentVoteTransitions([set()], latest([]));
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t0, vote: true, flagLedgerIndex: 256 },
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('derives a no transition from absence in a newer observed set (validator stopped voting)', () => {
        const d = decideAmendmentVoteTransitions(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, amendmentIds: [] })],
            latest([['VA', amendmentA, { vote: true, flagLedgerIndex: 256 }]]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t1, vote: false, flagLedgerIndex: 512 },
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('emits no transition when the vote did not change across flag ledgers', () => {
        const yes = decideAmendmentVoteTransitions(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1 })],
            latest([['VA', amendmentA, { vote: true, flagLedgerIndex: 256 }]]),
        );
        expect(yes.transitions).toEqual([]);
        const no = decideAmendmentVoteTransitions(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, amendmentIds: [] })],
            latest([['VA', amendmentA, { vote: false, flagLedgerIndex: 256 }]]),
        );
        expect(no.transitions).toEqual([]);
    });

    it('derives a yes-to-no flip from a previously-no amendment reappearing', () => {
        const d = decideAmendmentVoteTransitions(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1 })],
            latest([['VA', amendmentA, { vote: false, flagLedgerIndex: 256 }]]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t1, vote: true, flagLedgerIndex: 512 },
        ]);
    });

    it('fences out a set strictly older than the latest evidence for an amendment', () => {
        const d = decideAmendmentVoteTransitions(
            [set({ flagLedgerIndex: 256 as LedgerIndex, changedAt: t0, amendmentIds: [] })],
            latest([['VA', amendmentA, { vote: true, flagLedgerIndex: 512 }]]),
        );
        expect(d.transitions).toEqual([]);
        expect(d.conflicts).toEqual([]);
    });

    it('does not fence a set at exactly the latest flag ledger (boundary is strictly-less)', () => {
        // Same flag, same vote: an exact replay is neither a transition nor a conflict.
        const replay = decideAmendmentVoteTransitions(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1 })],
            latest([['VA', amendmentA, { vote: true, flagLedgerIndex: 512 }]]),
        );
        expect(replay).toEqual({ transitions: [], conflicts: [] });
        // Same flag, absent where a yes is recorded: contradictory evidence, first evidence wins.
        const contradiction = decideAmendmentVoteTransitions(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, amendmentIds: [] })],
            latest([['VA', amendmentA, { vote: true, flagLedgerIndex: 512 }]]),
        );
        expect(contradiction.transitions).toEqual([]);
        expect(contradiction.conflicts).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t1, vote: false, flagLedgerIndex: 512 },
        ]);
    });

    it('folds one batch in flag-ledger order regardless of arrival order (yes, no, yes)', () => {
        const d = decideAmendmentVoteTransitions(
            [
                set({ flagLedgerIndex: 768 as LedgerIndex, changedAt: t2 }),
                set({ flagLedgerIndex: 256 as LedgerIndex, changedAt: t0 }),
                set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, amendmentIds: [] }),
            ],
            latest([]),
        );
        expect(d.transitions.map((t) => [t.vote, t.flagLedgerIndex])).toEqual([
            [true, 256],
            [false, 512],
            [true, 768],
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('quarantines an in-batch same-flag contradiction, first evidence wins', () => {
        const d = decideAmendmentVoteTransitions(
            [set({ changedAt: t0 }), set({ changedAt: t1, amendmentIds: [] })],
            latest([]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t0, vote: true, flagLedgerIndex: 256 },
        ]);
        expect(d.conflicts).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t1, vote: false, flagLedgerIndex: 256 },
        ]);
    });

    it('quarantines an in-batch same-flag yes contradicting a pending no', () => {
        // The no lands first (derived from absence against persisted evidence), then a set at the
        // same flag says yes. The pending no wins and the yes is surfaced as the conflict.
        const d = decideAmendmentVoteTransitions(
            [
                set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t0, amendmentIds: [] }),
                set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1 }),
            ],
            latest([['VA', amendmentA, { vote: true, flagLedgerIndex: 256 }]]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t0, vote: false, flagLedgerIndex: 512 },
        ]);
        expect(d.conflicts).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t1, vote: true, flagLedgerIndex: 512 },
        ]);
    });

    it('collapses an in-batch exact duplicate to one transition without a conflict', () => {
        const d = decideAmendmentVoteTransitions([set({ changedAt: t0 }), set({ changedAt: t1 })], latest([]));
        expect(d.transitions).toHaveLength(1);
        expect(d.conflicts).toEqual([]);
    });

    it('does not flip in-batch memory to a quarantined yes, so no spurious no follows', () => {
        const d = decideAmendmentVoteTransitions(
            [
                set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t0, amendmentIds: [] }),
                set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1 }),
                set({ flagLedgerIndex: 768 as LedgerIndex, changedAt: t2, amendmentIds: [] }),
            ],
            latest([['VA', amendmentA, { vote: true, flagLedgerIndex: 256 }]]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t0, vote: false, flagLedgerIndex: 512 },
        ]);
        expect(d.conflicts).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t1, vote: true, flagLedgerIndex: 512 },
        ]);
    });

    it('still emits a later clean transition after a quarantined yes left memory as no', () => {
        const d = decideAmendmentVoteTransitions(
            [
                set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t0, amendmentIds: [] }),
                set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1 }),
                set({ flagLedgerIndex: 768 as LedgerIndex, changedAt: t2 }),
            ],
            latest([['VA', amendmentA, { vote: true, flagLedgerIndex: 256 }]]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t0, vote: false, flagLedgerIndex: 512 },
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t2, vote: true, flagLedgerIndex: 768 },
        ]);
        expect(d.conflicts).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t1, vote: true, flagLedgerIndex: 512 },
        ]);
    });

    it('does not flip in-batch memory to a quarantined yes, so a later present still emits its yes', () => {
        // Persisted no at 512. Present at 512 contradicts it (quarantined, no wins), and present at
        // the newer flag 768 is genuine new evidence that must still emit its yes: the quarantined
        // present must not flip in-batch memory to yes, which would silently swallow the 768 yes.
        const d = decideAmendmentVoteTransitions(
            [
                set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t0 }),
                set({ flagLedgerIndex: 768 as LedgerIndex, changedAt: t1 }),
            ],
            latest([['VA', amendmentA, { vote: false, flagLedgerIndex: 512 }]]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t1, vote: true, flagLedgerIndex: 768 },
        ]);
        expect(d.conflicts).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t0, vote: true, flagLedgerIndex: 512 },
        ]);
    });

    it('quarantines a same-flag present contradicting a persisted no, first evidence wins', () => {
        const d = decideAmendmentVoteTransitions(
            [set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t0 })],
            latest([['VA', amendmentA, { vote: false, flagLedgerIndex: 512 }]]),
        );
        expect(d.transitions).toEqual([]);
        expect(d.conflicts).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t0, vote: true, flagLedgerIndex: 512 },
        ]);
    });

    it('mirrors the presence case for absence: same-flag absent quarantines and a later absent still emits its no', () => {
        const d = decideAmendmentVoteTransitions(
            [
                set({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t0, amendmentIds: [] }),
                set({ flagLedgerIndex: 768 as LedgerIndex, changedAt: t1, amendmentIds: [] }),
            ],
            latest([['VA', amendmentA, { vote: true, flagLedgerIndex: 512 }]]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t1, vote: false, flagLedgerIndex: 768 },
        ]);
        expect(d.conflicts).toEqual([
            { validatorMasterKey: 'VA', amendmentId: amendmentA, changedAt: t0, vote: false, flagLedgerIndex: 512 },
        ]);
    });

    it('keys transitions per validator, so one validator absence never speaks for another', () => {
        const d = decideAmendmentVoteTransitions(
            [
                set({ amendmentIds: [amendmentA, amendmentB] }),
                set({ validatorMasterKey: validatorB, amendmentIds: [] }),
            ],
            latest([]),
        );
        // Validator B voted for nothing and has no prior yes votes: no transitions at all for B.
        expect(d.transitions.map((t) => [t.validatorMasterKey, t.amendmentId, t.vote])).toEqual([
            ['VA', amendmentA, true],
            ['VA', amendmentB, true],
        ]);
        expect(d.conflicts).toEqual([]);
    });
});
