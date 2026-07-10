import { MANIFEST_REVOCATION_SEQUENCE, Result } from '@vhs-plus/domain';
import type { ManifestSequence } from '@vhs-plus/domain';
import type { RawFieldsManifestMessage } from './types.ts';

/** A stream manifest reduced to the fields needed by stream fact conversion. */
export interface NormalizedStreamManifest {
    readonly masterKey: string;
    readonly signingKey: string | null;
    readonly sequence: ManifestSequence;
    readonly domain: string | null;
    readonly revoked: boolean;
    readonly manifest: string | null;
}

/**
 * Normalize a `manifestReceived` payload by plain field mapping: the stream already carries decoded
 * keys. If a raw manifest blob is also present, downstream code may decode it for stronger evidence.
 */
export function normalizeStreamManifest(raw: RawFieldsManifestMessage): Result<NormalizedStreamManifest, Error> {
    const revoked = raw.seq === MANIFEST_REVOCATION_SEQUENCE;
    if (revoked && raw.signingKey !== null) {
        return Result.err(new Error('manifest revocation claim cannot carry a signing key'));
    }

    return Result.ok({
        masterKey: raw.masterKey,
        signingKey: revoked ? null : raw.signingKey,
        sequence: raw.seq,
        domain: raw.domain,
        revoked,
        manifest: raw.manifest,
    });
}
