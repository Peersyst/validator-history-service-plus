import { describe, expect, it } from '@jest/globals';
import {
    decideValidatorStatusTransitions,
    type LedgerIndex,
    type ValidatorMasterPublicKey,
    type ValidatorStatusCurrent,
    type ValidatorStatusObservation,
    type XrplServerVersion,
} from '../src/index.ts';

const validatorA = 'VA' as ValidatorMasterPublicKey;
const validatorB = 'VB' as ValidatorMasterPublicKey;

const t0 = new Date('2026-01-01T00:00:00.000Z');
const t1 = new Date('2026-01-02T00:00:00.000Z');
const t2 = new Date('2026-01-03T00:00:00.000Z');

function obs(over: Partial<ValidatorStatusObservation> = {}): ValidatorStatusObservation {
    return {
        validatorMasterKey: validatorA,
        changedAt: t0,
        version: '1' as XrplServerVersion,
        flagLedgerIndex: 256 as LedgerIndex,
        ...over,
    };
}

function latest(
    entries: readonly [string, { version: string; flagLedgerIndex: number }][],
): ReadonlyMap<ValidatorMasterPublicKey, ValidatorStatusCurrent> {
    return new Map(
        entries.map(([key, value]) => [
            key as ValidatorMasterPublicKey,
            { version: value.version as XrplServerVersion, flagLedgerIndex: value.flagLedgerIndex as LedgerIndex },
        ]),
    );
}

describe('decideValidatorStatusTransitions', () => {
    it('returns an empty decision for an empty batch', () => {
        expect(decideValidatorStatusTransitions([], latest([]))).toEqual({ transitions: [], conflicts: [] });
    });

    it('derives a transition on the first observed version when no status is known yet', () => {
        const d = decideValidatorStatusTransitions([obs()], latest([]));
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', changedAt: t0, version: '1', flagLedgerIndex: 256 },
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('emits no transition when the version did not change across flag ledgers', () => {
        const d = decideValidatorStatusTransitions(
            [obs({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1 })],
            latest([['VA', { version: '1', flagLedgerIndex: 256 }]]),
        );
        expect(d.transitions).toEqual([]);
        expect(d.conflicts).toEqual([]);
    });

    it('derives a transition when the version changed across flag ledgers', () => {
        const d = decideValidatorStatusTransitions(
            [obs({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, version: '2' as XrplServerVersion })],
            latest([['VA', { version: '1', flagLedgerIndex: 256 }]]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', changedAt: t1, version: '2', flagLedgerIndex: 512 },
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('fences out a signal strictly older than the latest evidence for a validator', () => {
        const d = decideValidatorStatusTransitions(
            [obs({ flagLedgerIndex: 256 as LedgerIndex, changedAt: t0, version: '9' as XrplServerVersion })],
            latest([['VA', { version: '2', flagLedgerIndex: 512 }]]),
        );
        expect(d.transitions).toEqual([]);
        expect(d.conflicts).toEqual([]);
    });

    it('does not fence a signal at exactly the latest flag ledger (boundary is strictly-less)', () => {
        // Same flag, same version: an exact replay is neither a transition nor a conflict.
        const replay = decideValidatorStatusTransitions(
            [obs({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, version: '2' as XrplServerVersion })],
            latest([['VA', { version: '2', flagLedgerIndex: 512 }]]),
        );
        expect(replay).toEqual({ transitions: [], conflicts: [] });
        // Same flag, changed version against persisted evidence: contradictory, first evidence wins, so
        // this is a conflict and no transition. The domain owns this verdict because it owns batch
        // memory: the repository precheck fires only after the domain fold has finished, so it arrives
        // too late to protect in-batch memory (it would report the contradiction but the fold would
        // already have flipped memory to the losing version, silently swallowing a later genuine one).
        // The precheck is a backstop for replays and races, not the owner of the same-flag rule.
        const changed = decideValidatorStatusTransitions(
            [obs({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, version: '9' as XrplServerVersion })],
            latest([['VA', { version: '2', flagLedgerIndex: 512 }]]),
        );
        expect(changed.transitions).toEqual([]);
        expect(changed.conflicts).toEqual([
            { validatorMasterKey: 'VA', changedAt: t1, version: '9', flagLedgerIndex: 512 },
        ]);
    });

    it('does not flip in-batch memory to a conflicting version, so a later change still emits its transition', () => {
        // Persisted v2@512. A changed v9 at the same flag 512 contradicts it (conflict, v2 wins), and
        // v9 at the newer flag 768 is genuine new evidence that must still emit its transition: the
        // conflicting v9@512 must not flip in-batch memory to v9, which would fold v9@768 into an
        // accepted-version refresh and silently swallow it.
        const d = decideValidatorStatusTransitions(
            [
                obs({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t0, version: '9' as XrplServerVersion }),
                obs({ flagLedgerIndex: 768 as LedgerIndex, changedAt: t1, version: '9' as XrplServerVersion }),
            ],
            latest([['VA', { version: '2', flagLedgerIndex: 512 }]]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', changedAt: t1, version: '9', flagLedgerIndex: 768 },
        ]);
        expect(d.conflicts).toEqual([{ validatorMasterKey: 'VA', changedAt: t0, version: '9', flagLedgerIndex: 512 }]);
    });

    it('reports a same-flag changed version contradicting persisted evidence, first evidence wins', () => {
        const d = decideValidatorStatusTransitions(
            [obs({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t0, version: '9' as XrplServerVersion })],
            latest([['VA', { version: '2', flagLedgerIndex: 512 }]]),
        );
        expect(d.transitions).toEqual([]);
        expect(d.conflicts).toEqual([{ validatorMasterKey: 'VA', changedAt: t0, version: '9', flagLedgerIndex: 512 }]);
    });

    it('folds one batch in flag-ledger order regardless of arrival order', () => {
        const d = decideValidatorStatusTransitions(
            [
                obs({ flagLedgerIndex: 768 as LedgerIndex, changedAt: t2, version: '3' as XrplServerVersion }),
                obs({ flagLedgerIndex: 256 as LedgerIndex, changedAt: t0, version: '1' as XrplServerVersion }),
                obs({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, version: '2' as XrplServerVersion }),
            ],
            latest([]),
        );
        expect(d.transitions.map((t) => [t.version, t.flagLedgerIndex])).toEqual([
            ['1', 256],
            ['2', 512],
            ['3', 768],
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('reports an in-batch same-flag contradiction, first evidence wins', () => {
        const d = decideValidatorStatusTransitions(
            [
                obs({ changedAt: t0, version: '1' as XrplServerVersion }),
                obs({ changedAt: t1, version: '9' as XrplServerVersion }),
            ],
            latest([]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', changedAt: t0, version: '1', flagLedgerIndex: 256 },
        ]);
        expect(d.conflicts).toEqual([{ validatorMasterKey: 'VA', changedAt: t1, version: '9', flagLedgerIndex: 256 }]);
    });

    it('collapses an in-batch exact duplicate to one transition without a conflict', () => {
        const d = decideValidatorStatusTransitions([obs({ changedAt: t0 }), obs({ changedAt: t1 })], latest([]));
        expect(d.transitions).toHaveLength(1);
        expect(d.conflicts).toEqual([]);
    });

    it('keys transitions per validator, so one validator signal never speaks for another', () => {
        const d = decideValidatorStatusTransitions(
            [
                obs({ version: '1' as XrplServerVersion }),
                obs({ validatorMasterKey: validatorB, version: '2' as XrplServerVersion }),
            ],
            latest([]),
        );
        expect(d.transitions.map((t) => [t.validatorMasterKey, t.version])).toEqual([
            ['VA', '1'],
            ['VB', '2'],
        ]);
        expect(d.conflicts).toEqual([]);
    });

    it('does not flip in-batch memory to a conflicting version, so no spurious transition follows', () => {
        const d = decideValidatorStatusTransitions(
            [
                obs({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t0, version: '2' as XrplServerVersion }),
                obs({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, version: '9' as XrplServerVersion }),
                obs({ flagLedgerIndex: 768 as LedgerIndex, changedAt: t2, version: '2' as XrplServerVersion }),
            ],
            latest([['VA', { version: '1', flagLedgerIndex: 256 }]]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', changedAt: t0, version: '2', flagLedgerIndex: 512 },
        ]);
        expect(d.conflicts).toEqual([{ validatorMasterKey: 'VA', changedAt: t1, version: '9', flagLedgerIndex: 512 }]);
    });

    it('still emits a later clean transition after a conflicting version left memory unchanged', () => {
        const d = decideValidatorStatusTransitions(
            [
                obs({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t0, version: '2' as XrplServerVersion }),
                obs({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, version: '9' as XrplServerVersion }),
                obs({ flagLedgerIndex: 768 as LedgerIndex, changedAt: t2, version: '9' as XrplServerVersion }),
            ],
            latest([['VA', { version: '1', flagLedgerIndex: 256 }]]),
        );
        expect(d.transitions).toEqual([
            { validatorMasterKey: 'VA', changedAt: t0, version: '2', flagLedgerIndex: 512 },
            { validatorMasterKey: 'VA', changedAt: t2, version: '9', flagLedgerIndex: 768 },
        ]);
        expect(d.conflicts).toEqual([{ validatorMasterKey: 'VA', changedAt: t1, version: '9', flagLedgerIndex: 512 }]);
    });
});
