import type { DecodedManifestObservation } from './manifest.ts';
import type { ManifestSequence, UnlListSequence } from './values/manifest-sequence.ts';
import type { PublisherMasterPublicKey, PublisherSigningPublicKey } from './values/publisher-public-key.ts';
import type { ValidatorMasterPublicKey } from './values/validator-public-key.ts';

/** Publisher manifest evidence bundled with an accepted validator-list response. */
export interface PublisherManifestObservation {
    readonly publisherPublicKey: PublisherMasterPublicKey;
    readonly seq: ManifestSequence;
    readonly observedAt: Date;
    readonly signingKey: PublisherSigningPublicKey | null;
    readonly domain: string | null;
    readonly revoked: boolean;
    readonly manifestHex: string;
}

/**
 * One validator entry in an accepted publisher UNL snapshot. The embedded manifest is optional on
 * the wire (rippled only requires `validation_public_key`), so membership can be recorded without
 * manifest evidence.
 */
export interface UnlSnapshotEntryObservation {
    readonly validatorMasterKey: ValidatorMasterPublicKey;
    readonly validatorManifestSeq: ManifestSequence | null;
    readonly manifest: DecodedManifestObservation | null;
}

/** One signed publisher UNL list blob and its decoded membership evidence. */
export interface UnlSnapshotObservation {
    readonly publisherPublicKey: PublisherMasterPublicKey;
    readonly publisherName: string | null;
    readonly sourceUri: string;
    readonly listSequence: UnlListSequence;
    readonly version: 1 | 2;
    readonly effectiveTime: Date | null;
    readonly expirationTime: Date;
    readonly acceptedAt: Date;
    readonly blob: string;
    readonly blobSha256: string;
    readonly signature: string;
    readonly publisherManifest: PublisherManifestObservation;
    readonly entries: readonly UnlSnapshotEntryObservation[];
}
