import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import { normalizeStreamManifest } from '../../src/streams/manifest.ts';

describe('normalizeStreamManifest', () => {
    it('maps fields directly and keeps domain verification out of scope', () => {
        const result = normalizeStreamManifest({
            masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
            seq: 2,
            signingKey: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
            domain: 'example.com',
            manifest: null,
            networkId: null,
        });
        if (Result.isError(result)) {
            throw result.error;
        }

        expect(result.value).toEqual({
            masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
            signingKey: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
            sequence: 2,
            domain: 'example.com',
            revoked: false,
            manifest: null,
        });
    });

    it('marks the max sequence as a revocation and stores no signing key', () => {
        const result = normalizeStreamManifest({
            masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
            seq: 4294967295,
            signingKey: null,
            domain: null,
            manifest: null,
            networkId: null,
        });
        if (Result.isError(result)) {
            throw result.error;
        }

        expect(result.value.revoked).toBe(true);
        expect(result.value.signingKey).toBeNull();
    });

    it('fails a non-revocation manifest that carries no signing key', () => {
        const result = normalizeStreamManifest({
            masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
            seq: 3,
            signingKey: null,
            domain: null,
            manifest: null,
            networkId: null,
        });

        expect(Result.isError(result)).toBe(true);
    });
});
