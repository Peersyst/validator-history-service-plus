import type { ActiveManifestSequence, RevocationManifestSequence } from './values/manifest-sequence.ts';
import type { ValidatorMasterPublicKey, ValidatorSigningPublicKey } from './values/validator-public-key.ts';

interface ManifestEvidenceBase {
    readonly masterKey: ValidatorMasterPublicKey;
    readonly observedAt: Date;
    readonly domain: string | null;
}

/** Signature-verified active manifest evidence decoded from a serialized XRPL manifest. */
export interface VerifiedActiveManifestObservation extends ManifestEvidenceBase {
    readonly evidence: 'verified';
    readonly seq: ActiveManifestSequence;
    readonly signingKey: ValidatorSigningPublicKey;
    readonly revoked: false;
    readonly manifestHex: string;
}

/** Signature-verified manifest revocation evidence. */
export interface VerifiedRevokedManifestObservation extends ManifestEvidenceBase {
    readonly evidence: 'verified';
    readonly seq: RevocationManifestSequence;
    readonly signingKey: null;
    readonly revoked: true;
    readonly manifestHex: string;
}

export type VerifiedManifestObservation = VerifiedActiveManifestObservation | VerifiedRevokedManifestObservation;

/**
 * A weaker structured claim relayed without a signed manifest blob. Active claims may omit a signing
 * key, but revocation claims cannot carry one. Claims are stored for history and never warm identity
 * attribution.
 */
export type ManifestClaimObservation =
    | (ManifestEvidenceBase & {
          readonly evidence: 'claim';
          readonly seq: ActiveManifestSequence;
          readonly signingKey: ValidatorSigningPublicKey | null;
          readonly revoked: false;
      })
    | (ManifestEvidenceBase & {
          readonly evidence: 'claim';
          readonly seq: RevocationManifestSequence;
          readonly signingKey: null;
          readonly revoked: true;
      });

/** One verified manifest or weaker structured manifest claim observed by the process. */
export type ManifestObservation = VerifiedManifestObservation | ManifestClaimObservation;

type WithoutObservedAt<T> = T extends unknown ? Omit<T, 'observedAt'> : never;

/** One decoded, signature-verified manifest before a persistence boundary stamps source time. */
export type DecodedManifestObservation = WithoutObservedAt<VerifiedManifestObservation>;

/**
 * The evidence two manifest candidates contending for one `(masterKey, seq)` carry, projected to the
 * persistence-facing primitive shape. Signature-verified evidence carries a non-null `manifestHex`; a
 * weaker relayed claim carries null. One comparator over this shape orders both the in-memory
 * signing-key cache candidates and the persisted changelog rows, so the two arbitrate an equal-sequence
 * conflict identically without any acknowledgment channel from the write path back to the cache.
 */
export interface ManifestCandidateEvidence {
    readonly signingKey: ValidatorSigningPublicKey | null;
    readonly domain: string | null;
    readonly revoked: boolean;
    readonly manifestHex: string | null;
}

/**
 * Canonical total order over same-`(masterKey, seq)` manifest candidates. A negative result means
 * `left` is the winner. Signature-verified evidence (non-null `manifestHex`) outranks a blobless claim.
 * Among candidates of equal verification a stable serialization of the remaining evidence breaks the
 * tie, so opposite arrival orders converge on the same winner. Identical evidence compares equal, which
 * lets callers treat a pure replay as a no-op rather than a conflict.
 */
export function compareManifestCandidates(left: ManifestCandidateEvidence, right: ManifestCandidateEvidence): number {
    const leftVerified = left.manifestHex !== null;
    const rightVerified = right.manifestHex !== null;
    if (leftVerified !== rightVerified) {
        return leftVerified ? -1 : 1;
    }
    const leftEvidence = JSON.stringify([left.signingKey, left.domain, left.revoked, left.manifestHex]);
    const rightEvidence = JSON.stringify([right.signingKey, right.domain, right.revoked, right.manifestHex]);
    return leftEvidence < rightEvidence ? -1 : leftEvidence > rightEvidence ? 1 : 0;
}
