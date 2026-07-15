import { describe, expect, it } from '@jest/globals';
import { keepEarliestFirstSeenByKey } from '../src/index.ts';

describe('keepEarliestFirstSeenByKey', () => {
    it('keeps one identity per key using the earliest first_seen', () => {
        const anchors = keepEarliestFirstSeenByKey(
            [
                { masterKey: 'V1', firstSeen: new Date('2026-01-01T00:00:03.000Z') },
                { masterKey: 'V1', firstSeen: new Date('2026-01-01T00:00:02.000Z') },
                { masterKey: 'V2', firstSeen: new Date('2026-01-01T00:00:04.000Z') },
            ],
            (identity) => identity.masterKey,
        );

        expect(anchors).toEqual([
            { masterKey: 'V1', firstSeen: new Date('2026-01-01T00:00:02.000Z') },
            { masterKey: 'V2', firstSeen: new Date('2026-01-01T00:00:04.000Z') },
        ]);
    });

    it('returns an empty result for an empty input', () => {
        expect(keepEarliestFirstSeenByKey([], (identity: { masterKey: string }) => identity.masterKey)).toEqual([]);
    });

    it('keeps the first-encountered row when two share the earliest first_seen (strict tie-break)', () => {
        // The comparison is strict `<`, so an equal-timestamp later row never displaces the first one.
        const tie = new Date('2026-01-01T00:00:02.000Z');
        const anchors = keepEarliestFirstSeenByKey(
            [
                { masterKey: 'V1', firstSeen: tie, source: 'first' },
                { masterKey: 'V1', firstSeen: tie, source: 'second' },
            ],
            (identity) => identity.masterKey,
        );

        expect(anchors).toEqual([{ masterKey: 'V1', firstSeen: tie, source: 'first' }]);
    });
});
