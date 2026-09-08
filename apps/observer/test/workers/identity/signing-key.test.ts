import { describe, expect, it } from '@jest/globals';
import {
    classifyManifestSequence,
    decodePublicKey,
    encodePublicKey,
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
    it('seeds ML-DSA keys and preserves rotation and revocation rules across algorithms', () => {
        const longKey = (byte: number) => {
            const decoded = decodePublicKey(Buffer.alloc(1312, byte).toString('hex'), 'hex');
            if (Result.isError(decoded)) throw decoded.error;
            return encodePublicKey(decoded.value, 'base58');
        };
        const owner = masterKey(longKey(0x11));
        const first = signingKey(longKey(0x22));
        const next = signingKey(signingKeyOneValue);
        const cache = new SigningKeyResolverCache();
        expect(
            cache.seed([
                {
                    masterKey: owner,
                    signingKey: first,
                    seq: 1,
                    domain: null,
                    revoked: false,
                    manifestHex: 'AA',
                },
            ]),
        ).toBe(0);
        expect(cache.resolve(first)).toEqual({ masterKey: owner });
        cache.applyManifest(manifest(2, next, owner));
        expect(cache.resolve(first)).toBeNull();
        expect(cache.resolve(next)).toEqual({ masterKey: owner });
        cache.applyManifest(manifest(3, first, owner));
        expect(cache.resolve(next)).toBeNull();
        expect(cache.resolve(first)).toEqual({ masterKey: owner });
        cache.applyManifest(manifest(0xffffffff, null, owner));
        cache.applyManifest(manifest(3, first, owner));
        expect(cache.resolve(first)).toBeNull();
    });

    it('seeds valid snapshot rows and skips invalid rows without throwing', () => {
        const cache = new SigningKeyResolverCache();
        const firstSigningKey = signingKey(signingKeyOneValue);
        const secondSigningKey = signingKey(signingKeyTwoValue);

        expect(() =>
            cache.seed([
                {
                    signingKey: signingKeyOneValue,
                    masterKey: masterKeyValue,
                    seq: 1,
                    domain: null,
                    revoked: false,
                    manifestHex: 'AA',
                },
                {
                    signingKey: 'not-a-key',
                    masterKey: masterKeyTwoValue,
                    seq: 1,
                    domain: null,
                    revoked: false,
                    manifestHex: 'AA',
                },
                {
                    signingKey: signingKeyTwoValue,
                    masterKey: masterKeyTwoValue,
                    seq: 2,
                    domain: null,
                    revoked: false,
                    manifestHex: 'AA',
                },
            ]),
        ).not.toThrow();

        expect(cache.resolve(firstSigningKey)?.masterKey).toBe(masterKeyValue);
        expect(cache.resolve(secondSigningKey)?.masterKey).toBe(masterKeyTwoValue);
    });

    it('counts discarded rows and still resolves the valid row when a corrupt row is present', () => {
        const cache = new SigningKeyResolverCache();
        const validSigningKey = signingKey(signingKeyOneValue);

        const discarded = cache.seed([
            {
                signingKey: signingKeyOneValue,
                masterKey: masterKeyValue,
                seq: 1,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
            {
                signingKey: 'not-a-key',
                masterKey: masterKeyTwoValue,
                seq: 2,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);

        expect(discarded).toBe(1);
        expect(cache.resolve(validSigningKey)?.masterKey).toBe(masterKeyValue);
        // The corrupt signing key left its master's fence cold, so nothing resolves to it.
        expect(cache.resolve(signingKey(signingKeyTwoValue))).toBeNull();
    });

    it('reports zero discards when every seeded row parses', () => {
        const cache = new SigningKeyResolverCache();

        const discarded = cache.seed([
            {
                signingKey: signingKeyOneValue,
                masterKey: masterKeyValue,
                seq: 1,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
            {
                signingKey: signingKeyTwoValue,
                masterKey: masterKeyTwoValue,
                seq: 2,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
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

    it('arbitrates a same-sequence conflict by the canonical comparator, not arrival order', () => {
        const firstSigningKey = signingKey(signingKeyOneValue);
        const conflictingSigningKey = signingKey(signingKeyTwoValue);

        const forward = new SigningKeyResolverCache();
        forward.applyManifest(manifest(7, firstSigningKey));
        forward.applyManifest(manifest(7, conflictingSigningKey));

        const reverse = new SigningKeyResolverCache();
        reverse.applyManifest(manifest(7, conflictingSigningKey));
        reverse.applyManifest(manifest(7, firstSigningKey));

        // signingKeyTwoValue sorts canonically ahead of signingKeyOneValue, so it wins either order.
        // This is the same winner the persistence fold keeps, so cache and DB agree without a channel.
        expect(forward.resolve(conflictingSigningKey)?.masterKey).toBe(masterKeyValue);
        expect(forward.resolve(firstSigningKey)).toBeNull();
        expect(reverse.resolve(conflictingSigningKey)?.masterKey).toBe(masterKeyValue);
        expect(reverse.resolve(firstSigningKey)).toBeNull();
    });

    it('seeds the canonical same-sequence winner so a restarted cache agrees with the live one', () => {
        const firstSigningKey = signingKey(signingKeyOneValue);
        const conflictingSigningKey = signingKey(signingKeyTwoValue);

        const live = new SigningKeyResolverCache();
        live.applyManifest(manifest(7, firstSigningKey));
        live.applyManifest(manifest(7, conflictingSigningKey));

        // The boot snapshot carries the winner persistence kept (canonical winner signingKeyTwoValue).
        const restarted = new SigningKeyResolverCache();
        restarted.seed([
            {
                signingKey: signingKeyTwoValue,
                masterKey: masterKeyValue,
                seq: 7,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);

        expect(restarted.resolve(conflictingSigningKey)?.masterKey).toBe(
            live.resolve(conflictingSigningKey)?.masterKey,
        );
        expect(restarted.resolve(conflictingSigningKey)?.masterKey).toBe(masterKeyValue);
        expect(restarted.resolve(firstSigningKey)).toBeNull();
    });

    it('arbitrates a live same-sequence conflict against the seeded winner deterministically', () => {
        const canonicalWinner = signingKey(signingKeyTwoValue);
        const loser = signingKey(signingKeyOneValue);

        // Seed the canonically weaker candidate, then let its equivocating twin arrive live. The cache
        // retains the seeded evidence, so the comparator displaces it exactly as the DB fold would.
        const displaced = new SigningKeyResolverCache();
        displaced.seed([
            {
                signingKey: signingKeyOneValue,
                masterKey: masterKeyValue,
                seq: 7,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);
        displaced.applyManifest(manifest(7, canonicalWinner));
        expect(displaced.resolve(canonicalWinner)?.masterKey).toBe(masterKeyValue);
        expect(displaced.resolve(loser)).toBeNull();

        // Seeding the canonical winner is not displaced by the weaker live twin.
        const kept = new SigningKeyResolverCache();
        kept.seed([
            {
                signingKey: signingKeyTwoValue,
                masterKey: masterKeyValue,
                seq: 7,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);
        kept.applyManifest(manifest(7, loser));
        expect(kept.resolve(canonicalWinner)?.masterKey).toBe(masterKeyValue);
        expect(kept.resolve(loser)).toBeNull();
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

        cache.seed([
            { signingKey: null, masterKey: masterKeyValue, seq: 5, domain: null, revoked: true, manifestHex: 'AA' },
        ]);
        // An older manifest for the revoked master must be rejected by the stale-seq guard.
        cache.applyManifest(manifest(1, staleSigningKey));

        expect(cache.resolve(staleSigningKey)).toBeNull();
    });

    it('requires verified manifest evidence on every seeded snapshot row', () => {
        const cache = new SigningKeyResolverCache();
        cache.seed([
            {
                signingKey: signingKeyOneValue,
                masterKey: masterKeyValue,
                seq: 1,
                domain: null,
                revoked: false,
                // @ts-expect-error a null blob would downgrade a persisted verified winner to a claim
                manifestHex: null,
            },
        ]);
        expect(cache.resolve(signingKey(signingKeyOneValue))?.masterKey).toBe(masterKeyValue);
    });

    it('keeps a seeded verified winner rather than downgrading it to a claim a live manifest can displace', () => {
        // The snapshot carries the canonical winner's full verified evidence (manifest hex present). A
        // live equal-sequence manifest for a canonically weaker signing key is itself verified, so only
        // complete seed evidence stops it from displacing the winner: a seed that dropped the blob would
        // rank as a claim and lose to any live verified manifest.
        const winner = signingKey(signingKeyTwoValue);
        const weaker = signingKey(signingKeyOneValue);
        const cache = new SigningKeyResolverCache();
        cache.seed([
            {
                signingKey: signingKeyTwoValue,
                masterKey: masterKeyValue,
                seq: 7,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);
        cache.applyManifest(manifest(7, weaker));

        expect(cache.resolve(winner)?.masterKey).toBe(masterKeyValue);
        expect(cache.resolve(weaker)).toBeNull();
    });
});
