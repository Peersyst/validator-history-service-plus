import type { ManifestSequence } from './values/manifest-sequence.ts';
import type { ValidatorMasterPublicKey, ValidatorSigningPublicKey } from './values/validator-public-key.ts';

/**
 * One manifest the observer saw on the `manifests` stream, from a public manifest RPC backfill, or
 * from publisher-vouched UNL evidence. A revocation manifest (`seq = 0xFFFFFFFF` on the wire)
 * carries no signing key and sets `revoked`.
 */
export interface ManifestObservation {
    readonly masterKey: ValidatorMasterPublicKey;
    readonly seq: ManifestSequence;
    readonly observedAt: Date;
    readonly signingKey: ValidatorSigningPublicKey | null;
    readonly domain: string | null;
    readonly revoked: boolean;
    readonly manifestHex: string | null;
}

/** One decoded manifest shape before a persistence boundary stamps source time. */
export interface DecodedManifestObservation {
    readonly masterKey: ValidatorMasterPublicKey;
    readonly seq: ManifestSequence;
    readonly signingKey: ValidatorSigningPublicKey | null;
    readonly domain: string | null;
    readonly revoked: boolean;
    readonly manifestHex: string;
}
