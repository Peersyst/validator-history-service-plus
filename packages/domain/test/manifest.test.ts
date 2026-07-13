import { describe, expect, it } from '@jest/globals';
import {
    classifyManifestSequence,
    compareManifestCandidates,
    type ManifestCandidateEvidence,
    type ManifestClaimObservation,
    type ManifestSequence,
    type ValidatorMasterPublicKey,
    type ValidatorSigningPublicKey,
    type VerifiedManifestObservation,
} from '../src/index.ts';

const masterKey = 'master' as ValidatorMasterPublicKey;
const signingKey = 'signing' as ValidatorSigningPublicKey;
const seq = 1 as ManifestSequence;
const classifiedActive = classifyManifestSequence(seq);
const classifiedRevocation = classifyManifestSequence(0xffffffff as ManifestSequence);
if (classifiedActive.revoked || !classifiedRevocation.revoked) {
    throw new Error('manifest sequence fixtures were classified incorrectly');
}
const activeSeq = classifiedActive.seq;
const revocationSeq = classifiedRevocation.seq;
const observedAt = new Date('2026-07-01T00:00:00.000Z');

describe('manifest evidence', () => {
    it('represents verified active and revocation evidence coherently', () => {
        const active: VerifiedManifestObservation = {
            evidence: 'verified',
            masterKey,
            seq: activeSeq,
            observedAt,
            signingKey,
            domain: null,
            revoked: false,
            manifestHex: 'AA',
        };
        const revoked: VerifiedManifestObservation = {
            evidence: 'verified',
            masterKey,
            seq: revocationSeq,
            observedAt,
            signingKey: null,
            domain: null,
            revoked: true,
            manifestHex: 'BB',
        };

        expect(active.signingKey).toBe(signingKey);
        expect(revoked.signingKey).toBeNull();
    });

    it('represents a partial unverified claim without verified blob evidence', () => {
        const claim: ManifestClaimObservation = {
            evidence: 'claim',
            masterKey,
            seq: activeSeq,
            observedAt,
            signingKey: null,
            domain: 'example.com',
            revoked: false,
        };

        expect(claim.evidence).toBe('claim');
        expect('manifestHex' in claim).toBe(false);
    });

    it('makes contradictory verified signing-key and sequence shapes type errors', () => {
        const missingSigningKey = {
            evidence: 'verified',
            masterKey,
            seq,
            observedAt,
            signingKey: null,
            domain: null,
            revoked: false,
            manifestHex: 'AA',
        };
        const activeRevocationSequence = {
            evidence: 'verified',
            masterKey,
            seq: 0xffffffff as ManifestSequence,
            observedAt,
            signingKey,
            domain: null,
            revoked: false,
            manifestHex: 'AA',
        } as const;
        const revokedActiveSequence = {
            evidence: 'verified',
            masterKey,
            seq,
            observedAt,
            signingKey: null,
            domain: null,
            revoked: true,
            manifestHex: 'AA',
        } as const;

        // @ts-expect-error Active verified evidence must carry a signing key.
        const missingSigningKeyObservation: VerifiedManifestObservation = missingSigningKey;
        // @ts-expect-error Active verified evidence cannot carry the revocation sequence.
        const activeRevocationObservation: VerifiedManifestObservation = activeRevocationSequence;
        // @ts-expect-error Revoked verified evidence must carry the revocation sequence.
        const revokedActiveObservation: VerifiedManifestObservation = revokedActiveSequence;
        expect([missingSigningKeyObservation, activeRevocationObservation, revokedActiveObservation]).toHaveLength(3);
    });
});

describe('compareManifestCandidates', () => {
    const verified = (signingKey: string): ManifestCandidateEvidence => ({
        signingKey: signingKey as ValidatorSigningPublicKey,
        domain: null,
        revoked: false,
        manifestHex: 'AA',
    });
    const claim = (signingKey: string): ManifestCandidateEvidence => ({
        signingKey: signingKey as ValidatorSigningPublicKey,
        domain: null,
        revoked: false,
        manifestHex: null,
    });

    it('ranks signature-verified evidence ahead of a blobless claim in either order', () => {
        expect(compareManifestCandidates(verified('SK'), claim('SK'))).toBeLessThan(0);
        expect(compareManifestCandidates(claim('SK'), verified('SK'))).toBeGreaterThan(0);
    });

    it('breaks a same-verification tie by a stable order, picking the same winner in both orders', () => {
        const left = verified('SK');
        const right = verified('SK2');
        const forward = compareManifestCandidates(left, right);
        const reverse = compareManifestCandidates(right, left);

        expect(forward).toBeLessThan(0);
        expect(reverse).toBeGreaterThan(0);
        // The winner is the same regardless of which candidate is presented first.
        expect(Math.sign(forward)).toBe(-Math.sign(reverse));
    });

    it('compares identical evidence equal so a pure replay is a no-op, not a conflict', () => {
        expect(compareManifestCandidates(verified('SK'), verified('SK'))).toBe(0);
    });

    it('distinguishes candidates that differ only in domain or revoked flag', () => {
        const base = verified('SK');
        expect(compareManifestCandidates(base, { ...base, domain: 'example.com' })).not.toBe(0);
        expect(compareManifestCandidates(base, { ...base, revoked: true })).not.toBe(0);
    });
});
