// Structural twin guard for the two flag-ledger changelog folds. decideValidatorStatusTransitions and
// decideAmendmentVoteTransitions share one skeleton (flag-ledger sort, same-flag first-evidence-wins
// quarantine that does not flip in-batch memory, stale fence, accepted-only memory update). Their fold
// bodies legitimately differ (a scalar version compare vs a presence/absence two-loop over a nested
// map), so this file does not compare implementations. It drives both folds through one shared case
// matrix expressed only in the skeleton semantics and asserts they produce the same verdict, so a silent
// divergence in the shared skeleton fails CI instead of living only in the twin-warning prose on each
// fold header.
import { describe, expect, it } from '@jest/globals';
import {
    decideAmendmentVoteTransitions,
    decideValidatorStatusTransitions,
    type AmendmentId,
    type AmendmentVoteCurrent,
    type AmendmentVoteSetObservation,
    type LedgerIndex,
    type ValidatorMasterPublicKey,
    type ValidatorStatusCurrent,
    type ValidatorStatusObservation,
    type XrplServerVersion,
} from '../src/index.ts';

// Two abstract belief states the skeleton moves between. Each fold binds them to its own payload: the
// status fold to two server versions, the vote fold to presence (yes) and absence (no) of one amendment.
type Marker = 'X' | 'Y';

interface Signal {
    readonly marker: Marker;
    readonly flagLedgerIndex: number;
    readonly changedAt: Date;
}

interface PriorState {
    readonly marker: Marker;
    readonly flagLedgerIndex: number;
}

interface NormalizedEntry {
    readonly marker: Marker;
    readonly flagLedgerIndex: number;
    readonly changedAt: Date;
}

interface NormalizedDecision {
    readonly transitions: readonly NormalizedEntry[];
    readonly conflicts: readonly NormalizedEntry[];
}

// A fold seen only through the shared skeleton: a prior belief and a batch of signals in, normalized
// transitions and conflicts out. The concrete payload stays hidden behind the marker mapping so the case
// matrix cannot accidentally lean on either fold's private divergence.
interface TwinFold {
    readonly name: string;
    decide(prior: readonly PriorState[], signals: readonly Signal[]): NormalizedDecision;
}

const validatorKey = 'VA';
const validatorA = validatorKey as ValidatorMasterPublicKey;
const amendmentA = 'A'.repeat(64) as AmendmentId;

// Status fold binding: X and Y are two distinct server versions, so the scalar-compare fold sees a
// change on every X<->Y move and never on a same-marker refresh.
const markerToVersion: Record<Marker, string> = { X: '1', Y: '2' };
function versionToMarker(version: string): Marker {
    return version === markerToVersion.X ? 'X' : 'Y';
}

const statusFold: TwinFold = {
    name: 'decideValidatorStatusTransitions',
    decide(prior, signals) {
        const latest = new Map<string, ValidatorStatusCurrent>();
        for (const state of prior) {
            latest.set(validatorKey, {
                version: markerToVersion[state.marker],
                flagLedgerIndex: state.flagLedgerIndex,
            });
        }
        const observations: ValidatorStatusObservation[] = signals.map((signal) => ({
            validatorMasterKey: validatorA,
            changedAt: signal.changedAt,
            version: markerToVersion[signal.marker] as XrplServerVersion,
            flagLedgerIndex: signal.flagLedgerIndex as LedgerIndex,
        }));
        const decision = decideValidatorStatusTransitions(observations, latest);
        const normalize = (t: { version: string; flagLedgerIndex: number; changedAt: Date }): NormalizedEntry => ({
            marker: versionToMarker(t.version),
            flagLedgerIndex: t.flagLedgerIndex,
            changedAt: t.changedAt,
        });
        return { transitions: decision.transitions.map(normalize), conflicts: decision.conflicts.map(normalize) };
    },
};

// Vote fold binding: X is a yes (the amendment is present in the observed set), Y is a no (absent). A
// prior is a recorded vote for the single amendment, so the presence/absence two-loop sees the same
// skeleton moves as the scalar fold.
const voteFold: TwinFold = {
    name: 'decideAmendmentVoteTransitions',
    decide(prior, signals) {
        const latest = new Map<string, Map<string, AmendmentVoteCurrent>>();
        for (const state of prior) {
            latest.set(
                validatorKey,
                new Map([[amendmentA, { vote: state.marker === 'X', flagLedgerIndex: state.flagLedgerIndex }]]),
            );
        }
        const observations: AmendmentVoteSetObservation[] = signals.map((signal) => ({
            validatorMasterKey: validatorA,
            flagLedgerIndex: signal.flagLedgerIndex as LedgerIndex,
            changedAt: signal.changedAt,
            amendmentIds: signal.marker === 'X' ? [amendmentA] : [],
        }));
        const decision = decideAmendmentVoteTransitions(observations, latest);
        const normalize = (t: { vote: boolean; flagLedgerIndex: number; changedAt: Date }): NormalizedEntry => ({
            marker: t.vote ? 'X' : 'Y',
            flagLedgerIndex: t.flagLedgerIndex,
            changedAt: t.changedAt,
        });
        return { transitions: decision.transitions.map(normalize), conflicts: decision.conflicts.map(normalize) };
    },
};

const t0 = new Date('2026-01-01T00:00:00.000Z');
const t1 = new Date('2026-01-02T00:00:00.000Z');

const STALE = 256;
const BASE = 512;
const NEW = 768;

interface Case {
    readonly name: string;
    readonly prior: readonly PriorState[];
    readonly signals: readonly Signal[];
    readonly expected: NormalizedDecision;
}

// Every case is expressed only in the shared skeleton (prior belief plus flag-ledger signals) so both
// folds must agree. Cases that would exercise a fold's private divergence (a first observation with no
// prior emits for the scalar fold but a no-with-no-prior is inert for the vote fold) are deliberately
// absent: they are not shared semantics.
const cases: readonly Case[] = [
    {
        name: 'fences a signal strictly older than the latest evidence',
        prior: [{ marker: 'X', flagLedgerIndex: BASE }],
        signals: [{ marker: 'Y', flagLedgerIndex: STALE, changedAt: t0 }],
        expected: { transitions: [], conflicts: [] },
    },
    {
        name: 'quarantines a same-flag contradiction against persisted evidence, first evidence wins',
        prior: [{ marker: 'X', flagLedgerIndex: BASE }],
        signals: [{ marker: 'Y', flagLedgerIndex: BASE, changedAt: t0 }],
        expected: { transitions: [], conflicts: [{ marker: 'Y', flagLedgerIndex: BASE, changedAt: t0 }] },
    },
    {
        name: 'emits a transition when the belief changed at a newer flag',
        prior: [{ marker: 'X', flagLedgerIndex: BASE }],
        signals: [{ marker: 'Y', flagLedgerIndex: NEW, changedAt: t0 }],
        expected: { transitions: [{ marker: 'Y', flagLedgerIndex: NEW, changedAt: t0 }], conflicts: [] },
    },
    {
        name: 'emits nothing when an unchanged belief is refreshed at a newer flag',
        prior: [{ marker: 'X', flagLedgerIndex: BASE }],
        signals: [{ marker: 'X', flagLedgerIndex: NEW, changedAt: t0 }],
        expected: { transitions: [], conflicts: [] },
    },
    {
        name: 'does not flip in-batch memory to a quarantined belief, so a later genuine change still emits',
        prior: [{ marker: 'X', flagLedgerIndex: BASE }],
        signals: [
            { marker: 'Y', flagLedgerIndex: BASE, changedAt: t0 },
            { marker: 'Y', flagLedgerIndex: NEW, changedAt: t1 },
        ],
        expected: {
            transitions: [{ marker: 'Y', flagLedgerIndex: NEW, changedAt: t1 }],
            conflicts: [{ marker: 'Y', flagLedgerIndex: BASE, changedAt: t0 }],
        },
    },
    {
        name: 'quarantines an in-batch same-flag contradiction, first evidence wins',
        prior: [],
        signals: [
            { marker: 'X', flagLedgerIndex: BASE, changedAt: t0 },
            { marker: 'Y', flagLedgerIndex: BASE, changedAt: t1 },
        ],
        expected: {
            transitions: [{ marker: 'X', flagLedgerIndex: BASE, changedAt: t0 }],
            conflicts: [{ marker: 'Y', flagLedgerIndex: BASE, changedAt: t1 }],
        },
    },
    {
        name: 'updates in-batch memory on an accepted transition, so a same-marker refresh emits nothing',
        prior: [],
        signals: [
            { marker: 'X', flagLedgerIndex: BASE, changedAt: t0 },
            { marker: 'X', flagLedgerIndex: NEW, changedAt: t1 },
        ],
        expected: { transitions: [{ marker: 'X', flagLedgerIndex: BASE, changedAt: t0 }], conflicts: [] },
    },
];

describe('twin flag-ledger folds share one skeleton', () => {
    for (const testCase of cases) {
        it(testCase.name, () => {
            const status = statusFold.decide(testCase.prior, testCase.signals);
            const vote = voteFold.decide(testCase.prior, testCase.signals);
            // Both folds must reach the shared expected verdict and therefore agree with each other. If
            // one skeleton diverges its own assertion fails and names which twin broke.
            expect(status).toEqual(testCase.expected);
            expect(vote).toEqual(testCase.expected);
        });
    }

    it('carries an accepted belief across calls so a persisted refresh at a newer flag is inert', () => {
        for (const fold of [statusFold, voteFold]) {
            const first = fold.decide([], [{ marker: 'X', flagLedgerIndex: BASE, changedAt: t0 }]);
            expect(first).toEqual({
                transitions: [{ marker: 'X', flagLedgerIndex: BASE, changedAt: t0 }],
                conflicts: [],
            });
            // Feed the accepted belief back as prior state (a persistence round-trip) and re-observe the
            // same marker at a newer flag: an unchanged value is never new evidence, so the call is inert.
            const second = fold.decide(
                [{ marker: 'X', flagLedgerIndex: BASE }],
                [{ marker: 'X', flagLedgerIndex: NEW, changedAt: t1 }],
            );
            expect(second).toEqual({ transitions: [], conflicts: [] });
        }
    });
});
