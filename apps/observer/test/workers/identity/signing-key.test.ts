import { describe, expect, it } from '@jest/globals';
import {
    classifyManifestSequence,
    parseManifestSequence,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    Result,
    type VerifiedManifestObservation,
    type ValidatorMasterPublicKey,
    type ValidatorSigningPublicKey,
} from '@vhs-plus/domain';
import { SigningKeyResolverCache } from '../../../src/workers/identity/signing-key.ts';

const masterKeyValue = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
const masterKeyTwoValue = 'nHBWa56Vr7csoFcCnEPzCCKVvnDQw3L28mATgHYQMGtbEfUjuYyB';
const signingKeyOneValue = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc';
const signingKeyTwoValue = 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb';

function masterKey(value = masterKeyValue): ValidatorMasterPublicKey {
    const parsed = parseValidatorMasterPublicKey(value);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function signingKey(value: string): ValidatorSigningPublicKey {
    const parsed = parseValidatorSigningPublicKey(value);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function manifest(
    seqValue: number,
    nextSigningKey: ValidatorSigningPublicKey | null,
    owner = masterKey(),
): VerifiedManifestObservation {
    const seq = parseManifestSequence(seqValue);
    if (Result.isError(seq)) {
        throw seq.error;
    }
    const classified = classifyManifestSequence(seq.value);
    const common = {
        evidence: 'verified' as const,
        masterKey: owner,
        observedAt: new Date('2026-07-02T00:00:00.000Z'),
        domain: null,
        manifestHex: 'AA',
    };
    if (nextSigningKey === null) {
        if (!classified.revoked) {
            throw new Error('revocation test manifest must use the revocation sequence');
        }
        return { ...common, seq: classified.seq, signingKey: null, revoked: true };
    }
    if (classified.revoked) {
        throw new Error('active test manifest cannot use the revocation sequence');
    }
    return { ...common, seq: classified.seq, signingKey: nextSigningKey, revoked: false };
}

describe('SigningKeyResolverCache', () => {
    it('seeds valid snapshot rows and skips invalid rows without throwing', () => {
        const cache = new SigningKeyResolverCache();
        const firstSigningKey = signingKey(signingKeyOneValue);
        const secondSigningKey = signingKey(signingKeyTwoValue);

        expect(() =>
            cache.seed([
                { signingKey: signingKeyOneValue, masterKey: masterKeyValue, seq: 1 },
                { signingKey: 'not-a-key', masterKey: masterKeyTwoValue, seq: 1 },
                { signingKey: signingKeyTwoValue, masterKey: masterKeyTwoValue, seq: 2 },
            ]),
        ).not.toThrow();

        expect(cache.resolve(firstSigningKey)?.masterKey).toBe(masterKeyValue);
        expect(cache.resolve(secondSigningKey)?.masterKey).toBe(masterKeyTwoValue);
    });

    it('counts discarded rows and still resolves the valid row when a corrupt row is present', () => {
        const cache = new SigningKeyResolverCache();
        const validSigningKey = signingKey(signingKeyOneValue);

        const discarded = cache.seed([
            { signingKey: signingKeyOneValue, masterKey: masterKeyValue, seq: 1 },
            { signingKey: 'not-a-key', masterKey: masterKeyTwoValue, seq: 2 },
        ]);

        expect(discarded).toBe(1);
        expect(cache.resolve(validSigningKey)?.masterKey).toBe(masterKeyValue);
        // The corrupt signing key left its master's fence cold, so nothing resolves to it.
        expect(cache.resolve(signingKey(signingKeyTwoValue))).toBeNull();
    });

    it('reports zero discards when every seeded row parses', () => {
        const cache = new SigningKeyResolverCache();

        const discarded = cache.seed([
            { signingKey: signingKeyOneValue, masterKey: masterKeyValue, seq: 1 },
            { signingKey: signingKeyTwoValue, masterKey: masterKeyTwoValue, seq: 2 },
        ]);

        expect(discarded).toBe(0);
    });

    it('evicts the previous signing key when a newer manifest rotates it', () => {
        const cache = new SigningKeyResolverCache();
        const oldSigningKey = signingKey(signingKeyOneValue);
        const newSigningKey = signingKey(signingKeyTwoValue);

        cache.applyManifest(manifest(1, oldSigningKey));
        cache.applyManifest(manifest(2, newSigningKey));

        expect(cache.resolve(oldSigningKey)).toBeNull();
        expect(cache.resolve(newSigningKey)?.masterKey).toBe(masterKeyValue);
    });

    it('evicts signing keys on revocation and ignores stale manifests after revocation', () => {
        const cache = new SigningKeyResolverCache();
        const oldSigningKey = signingKey(signingKeyOneValue);

        cache.applyManifest(manifest(1, oldSigningKey));
        cache.applyManifest(manifest(0xffffffff, null));
        cache.applyManifest(manifest(1, oldSigningKey));

        expect(cache.resolve(oldSigningKey)).toBeNull();
    });

    it('preserves the first signing key when the same sequence conflicts for one master', () => {
        const cache = new SigningKeyResolverCache();
        const firstSigningKey = signingKey(signingKeyOneValue);
        const conflictingSigningKey = signingKey(signingKeyTwoValue);

        cache.applyManifest(manifest(7, firstSigningKey));
        cache.applyManifest(manifest(7, conflictingSigningKey));

        expect(cache.resolve(firstSigningKey)?.masterKey).toBe(masterKeyValue);
        expect(cache.resolve(conflictingSigningKey)).toBeNull();
    });

    it('does not let a foreign master rotation evict another master mapping for the same signing key', () => {
        const cache = new SigningKeyResolverCache();
        const sharedSigningKey = signingKey(signingKeyOneValue);
        const firstMaster = masterKey();
        const foreignMaster = masterKey(masterKeyTwoValue);

        cache.applyManifest(manifest(1, sharedSigningKey, foreignMaster));
        cache.applyManifest(manifest(2, sharedSigningKey, firstMaster));
        cache.applyManifest(manifest(0xffffffff, null, foreignMaster));

        expect(cache.resolve(sharedSigningKey)?.masterKey).toBe(masterKeyValue);
    });

    it('does not create a resolution for self-signed manifests', () => {
        const cache = new SigningKeyResolverCache();
        const selfSigningKey = signingKey(masterKeyValue);

        cache.applyManifest(manifest(1, selfSigningKey));

        expect(cache.resolve(selfSigningKey)).toBeNull();
    });

    it('keeps a signing key on its new master when a replay of its previous manifest arrives', () => {
        const cache = new SigningKeyResolverCache();
        const sharedSigningKey = signingKey(signingKeyOneValue);
        const oldMaster = masterKey();
        const newMaster = masterKey(masterKeyTwoValue);

        cache.applyManifest(manifest(9, sharedSigningKey, oldMaster));
        cache.applyManifest(manifest(1, sharedSigningKey, newMaster));
        // Replay of the stale master-A/seq-9 manifest must be a pure no-op.
        cache.applyManifest(manifest(9, sharedSigningKey, oldMaster));

        expect(cache.resolve(sharedSigningKey)?.masterKey).toBe(masterKeyTwoValue);
    });

    it('seeds a fence-only entry for a revoked or signing-key-less row without resolving a key', () => {
        const cache = new SigningKeyResolverCache();
        const staleSigningKey = signingKey(signingKeyOneValue);

        cache.seed([{ signingKey: null, masterKey: masterKeyValue, seq: 5 }]);
        // An older manifest for the revoked master must be rejected by the stale-seq guard.
        cache.applyManifest(manifest(1, staleSigningKey));

        expect(cache.resolve(staleSigningKey)).toBeNull();
    });
});
