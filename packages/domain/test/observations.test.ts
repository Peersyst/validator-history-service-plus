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
});
