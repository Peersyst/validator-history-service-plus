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

function feature(
    amendmentId: AmendmentId,
    over: Partial<Omit<AmendmentFeatureObservation, 'amendmentId'>> = {},
): AmendmentFeatureObservation {
    return {
        amendmentId,
        name: null,
        enabled: false,
        ...over,
    };
}

function snapshot(amendments: readonly AmendmentFeatureObservation[] = []): AmendmentFeatureSnapshotObservation {
    return { observedAt, amendments };
}

function latest(entries: readonly [string, AmendmentStatusCurrent][]): ReadonlyMap<string, AmendmentStatusCurrent> {
    return new Map(entries);
}

describe('decideAmendmentStatusTransitions', () => {
    it('emits a baseline row per amendment on first sight', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA), feature(amendmentB, { enabled: true })]),
            latest([]),
        );
        expect(d).toEqual([
            { amendmentId: amendmentA, changedAt: observedAt, enabled: false },
            { amendmentId: amendmentB, changedAt: observedAt, enabled: true },
        ]);
    });

    it('emits for enabled flips', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA, { enabled: true })]),
            latest([[amendmentA, { enabled: false }]]),
        );

        expect(d).toEqual([{ amendmentId: amendmentA, changedAt: observedAt, enabled: true }]);
    });

    it('emits nothing for identical enabled status', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA, { enabled: true })]),
            latest([[amendmentA, { enabled: true }]]),
        );
        expect(d).toEqual([]);
    });

    it('counts nullable latest enabled as different from booleans', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA, { enabled: false }), feature(amendmentB, { enabled: true })]),
            latest([
                [amendmentA, { enabled: null }],
                [amendmentB, { enabled: null }],
            ]),
        );
        expect(d).toEqual([
            { amendmentId: amendmentA, changedAt: observedAt, enabled: false },
            { amendmentId: amendmentB, changedAt: observedAt, enabled: true },
        ]);
    });

    it('does not treat name difference alone as a status change', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA, { name: 'Known Name', enabled: true })]),
            latest([[amendmentA, { enabled: true }]]),
        );
        expect(d).toEqual([]);
    });

    it('does not emit for an amendment in latest status but missing from the snapshot', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentA)]),
            latest([[amendmentB, { enabled: true }]]),
        );
        expect(d).toEqual([{ amendmentId: amendmentA, changedAt: observedAt, enabled: false }]);
    });

    it('emits nothing for an empty snapshot', () => {
        expect(decideAmendmentStatusTransitions(snapshot(), latest([[amendmentA, { enabled: true }]]))).toEqual([]);
    });

    it('uses the first duplicate amendment id in one snapshot', () => {
        const d = decideAmendmentStatusTransitions(
            snapshot([feature(amendmentC, { enabled: true }), feature(amendmentC, { enabled: false })]),
            latest([]),
        );
        expect(d).toEqual([{ amendmentId: amendmentC, changedAt: observedAt, enabled: true }]);
    });
});
