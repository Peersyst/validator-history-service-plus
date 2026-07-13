import { describe, expect, it } from '@jest/globals';
import {
    decideNegativeUnlTransitions,
    type LedgerIndex,
    type NegativeUnlDecision,
    type NegativeUnlEntryObservation,
    type NegativeUnlOpenInterval,
    type NegativeUnlSnapshotObservation,
    type ValidatorMasterPublicKey,
} from '../src/index.ts';

const validatorA = 'VA' as ValidatorMasterPublicKey;
const validatorB = 'VB' as ValidatorMasterPublicKey;
const validatorC = 'VC' as ValidatorMasterPublicKey;
const validatorD = 'VD' as ValidatorMasterPublicKey;
const validatorE = 'VE' as ValidatorMasterPublicKey;

const ledgerCloseTime = new Date('2026-01-01T00:00:00.000Z');
const observedAt = new Date('2026-01-01T00:00:05.000Z');

function entry(validatorMasterKey: ValidatorMasterPublicKey, firstLedgerSequence: number): NegativeUnlEntryObservation {
    return { validatorMasterKey, firstLedgerSequence: firstLedgerSequence as LedgerIndex };
}

function snapshot(
    entries: readonly NegativeUnlEntryObservation[] = [],
    over: Partial<NegativeUnlSnapshotObservation> = {},
): NegativeUnlSnapshotObservation {
    return {
        ledgerIndex: 1024 as LedgerIndex,
        ledgerCloseTime,
        observedAt,
        entries,
        ...over,
    };
}

function open(validatorMasterKey: string, disabledFromIndex: number): NegativeUnlOpenInterval {
    return {
        validatorMasterKey: validatorMasterKey as ValidatorMasterPublicKey,
        disabledFromIndex: disabledFromIndex as LedgerIndex,
    };
}

function applyDecision(
    openIntervals: readonly NegativeUnlOpenInterval[],
    decision: NegativeUnlDecision,
): readonly NegativeUnlOpenInterval[] {
    const closed = new Set(decision.closes.map((close) => close.validatorMasterKey));
    return [
        ...openIntervals.filter((interval) => !closed.has(interval.validatorMasterKey)),
        ...decision.opens.map((interval) => ({
            validatorMasterKey: interval.validatorMasterKey,
            disabledFromIndex: interval.disabledFromIndex,
        })),
    ];
}

describe('decideNegativeUnlTransitions', () => {
    it('closes every open interval at the polled index and time for an empty snapshot', () => {
        const d = decideNegativeUnlTransitions(snapshot(), [open('VA', 100), open('VB', 200)]);
        expect(d).toEqual({
            closes: [
                { validatorMasterKey: 'VA', disabledToIndex: 1024, disabledToTime: ledgerCloseTime },
                { validatorMasterKey: 'VB', disabledToIndex: 1024, disabledToTime: ledgerCloseTime },
            ],
            opens: [],
            conflicts: [],
        });
    });

    it('returns an empty decision for an empty snapshot when nothing is open', () => {
        expect(decideNegativeUnlTransitions(snapshot(), [])).toEqual({ closes: [], opens: [], conflicts: [] });
    });

    it('opens on first sight of a validator entry', () => {
        const d = decideNegativeUnlTransitions(snapshot([entry(validatorA, 300)]), []);
        expect(d).toEqual({
            closes: [],
            opens: [{ validatorMasterKey: 'VA', disabledFromIndex: 300 }],
            conflicts: [],
        });
    });

    it('emits nothing when the same FirstLedgerSequence repeats across polls', () => {
        const d = decideNegativeUnlTransitions(snapshot([entry(validatorA, 300)]), [open('VA', 300)]);
        expect(d).toEqual({ closes: [], opens: [], conflicts: [] });
    });

    it('closes the old interval and opens a new one for a gap re-entry', () => {
        const d = decideNegativeUnlTransitions(snapshot([entry(validatorA, 450)]), [open('VA', 300)]);
        expect(d).toEqual({
            closes: [{ validatorMasterKey: 'VA', disabledToIndex: 450, disabledToTime: null }],
            opens: [{ validatorMasterKey: 'VA', disabledFromIndex: 450 }],
            conflicts: [],
        });
        expect(d.closes[0]?.disabledToIndex).toBeGreaterThanOrEqual(300);
    });

    it('surfaces a conflict without changing the open interval when observed from is lower', () => {
        const d = decideNegativeUnlTransitions(snapshot([entry(validatorA, 250)]), [open('VA', 300)]);
        expect(d).toEqual({
            closes: [],
            opens: [],
            conflicts: [
                { kind: 'entry_before_open', validatorMasterKey: 'VA', observedFromIndex: 250, openFromIndex: 300 },
            ],
        });
    });

    it('surfaces a conflict without closing when absence is from a ledger before the open interval', () => {
        const d = decideNegativeUnlTransitions(snapshot([], { ledgerIndex: 250 as LedgerIndex }), [open('VA', 300)]);
        expect(d).toEqual({
            closes: [],
            opens: [],
            conflicts: [
                {
                    kind: 'stale_absence_before_open',
                    validatorMasterKey: 'VA',
                    snapshotLedgerIndex: 250,
                    openFromIndex: 300,
                },
            ],
        });
    });

    it('treats the whole snapshot as stale when it predates any open interval', () => {
        const d = decideNegativeUnlTransitions(snapshot([], { ledgerIndex: 250 as LedgerIndex }), [
            open('VA', 100),
            open('VB', 300),
        ]);
        expect(d).toEqual({
            closes: [],
            opens: [],
            conflicts: [
                {
                    kind: 'stale_absence_before_open',
                    validatorMasterKey: 'VB',
                    snapshotLedgerIndex: 250,
                    openFromIndex: 300,
                },
            ],
        });
    });

    it('leaves intervals untouched when a stale whole snapshot still contains entries', () => {
        const d = decideNegativeUnlTransitions(
            snapshot([entry(validatorA, 100), entry(validatorC, 240)], { ledgerIndex: 250 as LedgerIndex }),
            [open('VA', 100), open('VB', 300)],
        );
        expect(d).toEqual({
            closes: [],
            opens: [],
            conflicts: [
                {
                    kind: 'stale_absence_before_open',
                    validatorMasterKey: 'VB',
                    snapshotLedgerIndex: 250,
                    openFromIndex: 300,
                },
            ],
        });
    });

    it('handles a mixed batch with closing, opening, no-op, gap re-entry, and conflict validators', () => {
        const d = decideNegativeUnlTransitions(
            snapshot([
                entry(validatorB, 210),
                entry(validatorC, 300),
                entry(validatorD, 450),
                entry(validatorE, 480),
            ]),
            [open('VA', 100), open('VC', 300), open('VD', 400), open('VE', 500)],
        );
        expect(d).toEqual({
            closes: [
                { validatorMasterKey: 'VA', disabledToIndex: 1024, disabledToTime: ledgerCloseTime },
                { validatorMasterKey: 'VD', disabledToIndex: 450, disabledToTime: null },
            ],
            opens: [
                { validatorMasterKey: 'VD', disabledFromIndex: 450 },
                { validatorMasterKey: 'VB', disabledFromIndex: 210 },
            ],
            conflicts: [
                { kind: 'entry_before_open', validatorMasterKey: 'VE', observedFromIndex: 480, openFromIndex: 500 },
            ],
        });
    });

    it('is empty on replay after applying its own closes and opens', () => {
        const s = snapshot([entry(validatorA, 100), entry(validatorB, 300), entry(validatorC, 400)]);
        const openIntervals = [open('VB', 200), open('VC', 400)];
        const first = decideNegativeUnlTransitions(s, openIntervals);
        const replayOpen = applyDecision(openIntervals, first);

        expect(decideNegativeUnlTransitions(s, replayOpen)).toEqual({ closes: [], opens: [], conflicts: [] });
    });
});
