import { encode } from 'ripple-binary-codec';

/**
 * Rebuilds the exact bytes a signature was made over: strip the signature fields, prepend the
 * domain-separation prefix, re-encode. Returns null when the decoded object cannot be re-encoded
 * (malformed field set). Manifest and STValidation verification must derive these bytes identically
 * apart from prefix and stripped fields, so the re-encode lives in exactly one place.
 */
export function signingDataHex(
    decoded: Record<string, unknown>,
    prefixHex: string,
    stripFields: readonly string[],
): string | null {
    const unsigned = { ...decoded };
    for (const field of stripFields) {
        delete unsigned[field];
    }
    try {
        return `${prefixHex}${encode(unsigned)}`;
    } catch {
        return null;
    }
}
