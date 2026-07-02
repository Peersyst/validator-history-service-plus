import { Result } from '@vhs-plus/domain';
import type { RawManifestMessage } from './types.ts';

/** A stream manifest reduced to the fields needed by stream fact conversion. */
export interface NormalizedStreamManifest {
    readonly masterKey: string;
    readonly signingKey: string | null;
    readonly sequence: number;
    readonly domain: string | null;
    readonly revoked: boolean;
}

// rippled encodes a key revocation as the maximum manifest sequence.
const REVOCATION_SEQ = 0xffffffff;

/**
 * Normalize a `manifestReceived` payload by plain field mapping: the stream already carries decoded
 * keys, so no blob decoding is needed. A revocation carries no usable signing key and stores null.
 */
export function normalizeStreamManifest(raw: RawManifestMessage): Result<NormalizedStreamManifest, Error> {
    const revoked = raw.seq === REVOCATION_SEQ;
    if (!revoked && raw.signingKey === null) {
        return Result.err(new Error('manifest is missing its signing key'));
    }

    return Result.ok({
        masterKey: raw.masterKey,
        signingKey: revoked ? null : raw.signingKey,
        sequence: raw.seq,
        domain: raw.domain,
        revoked,
    });
}
