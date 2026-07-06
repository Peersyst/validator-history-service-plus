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

function latest(entries: readonly [string, ValidatorStatusCurrent][]): ReadonlyMap<string, ValidatorStatusCurrent> {
    return new Map(entries);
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
        // Same flag, changed version: not fenced, so the changed-only gate emits a transition. Whether
        // it contradicts persisted evidence at that flag is the repository precheck's call, not the
        // domain's; the domain only fences on flag ledger and detects in-batch same-flag conflicts.
        const changed = decideValidatorStatusTransitions(
            [obs({ flagLedgerIndex: 512 as LedgerIndex, changedAt: t1, version: '9' as XrplServerVersion })],
            latest([['VA', { version: '2', flagLedgerIndex: 512 }]]),
        );
        expect(changed.transitions).toEqual([
            { validatorMasterKey: 'VA', changedAt: t1, version: '9', flagLedgerIndex: 512 },
        ]);
        expect(changed.conflicts).toEqual([]);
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

    it('quarantines an in-batch same-flag contradiction, first evidence wins', () => {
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

    it('does not flip in-batch memory to a quarantined version, so no spurious transition follows', () => {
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

    it('still emits a later clean transition after a quarantined version left memory unchanged', () => {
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
