import { describe, expect, it } from '@jest/globals';
import {
    decideAmendmentStatusTransitions,
    type AmendmentFeatureObservation,
    type AmendmentFeatureSnapshotObservation,
    type AmendmentId,
    type AmendmentStatusCurrent,
} from '../src/index.ts';

const amendmentA = 'A'.repeat(64) as AmendmentId;
const amendmentB = 'B'.repeat(64) as AmendmentId;
const amendmentC = 'C'.repeat(64) as AmendmentId;

const observedAt = new Date('2026-01-01T00:00:00.000Z');
const majorityAt = new Date('2025-12-20T00:00:00.000Z');
const correctedMajorityAt = new Date('2025-12-21T00:00:00.000Z');

function feature(
    amendmentId: AmendmentId,
    over: Partial<Omit<AmendmentFeatureObservation, 'amendmentId'>> = {},
): AmendmentFeatureObservation {
    return {
        amendmentId,
        name: null,
        enabled: false,
        majorityAt: null,
        ...over,
    };
}

function snapshot(amendments: readonly AmendmentFeatureObservation[] = []): AmendmentFeatureSnapshotObservation {
    return { observedAt, amendments };
}

function latest(
    entries: readonly [AmendmentId, AmendmentStatusCurrent][],
): ReadonlyMap<AmendmentId, AmendmentStatusCurrent> {
    return new Map(entries);
}

function transition(
    amendmentId: AmendmentId,
    enabled: boolean,
    transitionMajorityAt: Date | null,
): Record<string, unknown> {
    return { amendmentId, changedAt: observedAt, enabled, majorityAt: transitionMajorityAt };
}

describe('decideAmendmentStatusTransitions', () => {
    it('emits a baseline row per amendment on first sight', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA), feature(amendmentB, { enabled: true, majorityAt })]),
            latest([]),
        );
        expect(d).toEqual([transition(amendmentA, false, null), transition(amendmentB, true, majorityAt)]);
    });

    it('emits a majority gain', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA, { majorityAt })]),
            latest([[amendmentA, { enabled: false, majorityAt: null }]]),
        );
        expect(d).toEqual([transition(amendmentA, false, majorityAt)]);
    });

    it('compares majority timestamps by instant and suppresses an unchanged tuple', () => {
        const sameInstant = new Date(majorityAt.toISOString());
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA, { majorityAt: sameInstant })]),
            latest([[amendmentA, { enabled: false, majorityAt }]]),
        );
        expect(d).toEqual([]);
    });

    it('emits a corrected majority time', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA, { majorityAt: correctedMajorityAt })]),
            latest([[amendmentA, { enabled: false, majorityAt }]]),
        );
        expect(d).toEqual([transition(amendmentA, false, correctedMajorityAt)]);
    });

    it('emits a majority loss', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA)]),
            latest([[amendmentA, { enabled: false, majorityAt }]]),
        );
        expect(d).toEqual([transition(amendmentA, false, null)]);
    });

    it('emits an enabled-only change while preserving majority time', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA, { enabled: true, majorityAt })]),
            latest([[amendmentA, { enabled: false, majorityAt }]]),
        );
        expect(d).toEqual([transition(amendmentA, true, majorityAt)]);
    });

    it('emits one row for a combined enabled and majority change', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA, { enabled: true, majorityAt: correctedMajorityAt })]),
            latest([[amendmentA, { enabled: false, majorityAt }]]),
        );
        expect(d).toEqual([transition(amendmentA, true, correctedMajorityAt)]);
    });

    it('does not treat name difference alone as a status change', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA, { name: 'Known Name', enabled: true, majorityAt })]),
            latest([[amendmentA, { enabled: true, majorityAt }]]),
        );
        expect(d).toEqual([]);
    });

    it('does not emit for an amendment in latest status but missing from the snapshot', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA)]),
            latest([[amendmentB, { enabled: true, majorityAt }]]),
        );
        expect(d).toEqual([transition(amendmentA, false, null)]);
    });

    it('emits nothing for an empty snapshot', () => {
        expect(
            decideAmendmentStatusTransitions(snapshot(), latest([[amendmentA, { enabled: true, majorityAt }]])),
        ).toEqual([]);
    });

    it('uses the first duplicate amendment id in one snapshot', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([
                feature(amendmentC, { enabled: true, majorityAt }),
                feature(amendmentC, { enabled: false, majorityAt: null }),
            ]),
            latest([]),
        );
        expect(d).toEqual([transition(amendmentC, true, majorityAt)]);
    });
});
