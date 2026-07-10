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
