import { describe, expect, it } from '@jest/globals';
import { Result, type ManifestSequence } from '@vhs-plus/domain';
import { normalizeStreamManifest } from '../../src/streams/manifest.ts';

// The wire parser brands seq; construct branded fixtures without re-running the domain parser here.
const manifestSeq = (n: number): ManifestSequence => n as ManifestSequence;

describe('normalizeStreamManifest', () => {
    it('maps fields directly and keeps domain verification out of scope', () => {
        const result = normalizeStreamManifest({
            kind: 'fields',
            masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
            seq: manifestSeq(2),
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
            kind: 'fields',
            masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
            seq: manifestSeq(4294967295),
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

    it('rejects a revocation claim that carries a signing key instead of silently removing it', () => {
        const result = normalizeStreamManifest({
            kind: 'fields',
            masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
            seq: manifestSeq(4294967295),
            signingKey: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
            domain: null,
            manifest: null,
            networkId: null,
        });

        expect(Result.isError(result)).toBe(true);
    });

    it('preserves a partial non-revocation claim without a signing key', () => {
        const result = normalizeStreamManifest({
            kind: 'fields',
            masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
            seq: manifestSeq(3),
            signingKey: null,
            domain: null,
            manifest: null,
            networkId: null,
        });

        expect(Result.isError(result)).toBe(false);
        if (!Result.isError(result)) {
            expect(result.value.signingKey).toBeNull();
        }
    });
});
