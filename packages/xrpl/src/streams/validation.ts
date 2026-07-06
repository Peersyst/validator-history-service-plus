import { Result, type ValidatorSigningPublicKey } from '@vhs-plus/domain';
import { decode, encode } from 'ripple-binary-codec';
import { validatorSigningKeyFromHex, verifySafely } from '../manifest.ts';
import { readHexField, toStringArrayOrNull } from '../value-parsers.ts';
import type { RawValidationMessage } from './types.ts';

// STValidation signing prefix 'VAL\0' (0x56414C00): rippled prepends it to the serialized signing
// fields (every STValidation field except Signature) before signing, so verifying against it proves
// the message was produced by the holder of the embedded SigningPubKey.
const VALIDATION_SIGNING_PREFIX_HEX = '56414C00';

// Bit 0x00000001 of Flags is vfFullValidation: set on a full validation, clear on a partial.
const FULL_VALIDATION_FLAG = 0x00000001;

export type ValidationVerifyReason = 'missing_signed_data' | 'undecodable' | 'signature_invalid' | 'field_mismatch';

export class XrplValidationVerifyError extends Error {
    readonly reason: ValidationVerifyReason;

    constructor(reason: ValidationVerifyReason, message: string) {
        super(message);
        this.name = 'XrplValidationVerifyError';
        this.reason = reason;
    }
}

/**
 * The authenticated fields recovered from a signature-verified STValidation blob. The pipeline
 * consumes these decoded values, not the untrusted JSON envelope echoes, once both the signature and
 * the envelope cross-check pass.
 */
export interface VerifiedValidation {
    readonly signingPublicKey: ValidatorSigningPublicKey;
    readonly ledgerIndex: number;
    readonly ledgerHash: string;
    readonly full: boolean;
    readonly signingTime: number | null;
    // The authenticated amendment vote set. rippled omits the Amendments field entirely when the
    // validator votes for nothing, so null means an omitted (empty) vote set, distinct from any
    // present-but-empty array. The pipeline reads this instead of the relayer-editable JSON echo.
    readonly amendments: readonly string[] | null;
    // The authenticated 64-bit server version as canonical decimal text. rippled includes ServerVersion
    // only on pre-flag-ledger validations (same cadence as Amendments) and omits it when the validator
    // signs no version, so null means an omitted field. The pipeline reads this instead of the
    // relayer-editable JSON echo.
    readonly serverVersion: string | null;
}

/**
 * Verify a validations-stream message against the signed STValidation blob it carries in `data`.
 * Signing keys are public (they appear in manifests), so a structurally valid envelope proves
 * nothing: only the signature over the VAL-prefixed signing fields proves the holder of the signing
 * key produced this message. The decoded blob is then cross-checked against the JSON envelope the
 * pipeline keys on (signing key, ledger index, ledger hash, full flag): the signature covers the
 * blob, not the outer JSON, so a relayer can still edit the envelope, and any drift is field_mismatch.
 *
 * Pure: no IO, no clock, no cache. Both secp256k1 and ed25519 signing keys are supported, the same
 * as manifest verification.
 */
export function verifyValidationSignature(
    raw: RawValidationMessage,
): Result<VerifiedValidation, XrplValidationVerifyError> {
    if (raw.data === null || raw.data.trim().length === 0) {
        return Result.err(new XrplValidationVerifyError('missing_signed_data', 'validation is missing signed data'));
    }

    let decoded: Record<string, unknown>;
    try {
        decoded = decode(raw.data) as Record<string, unknown>;
    } catch (cause: unknown) {
        return Result.err(new XrplValidationVerifyError('undecodable', String(cause)));
    }

    const signingPubKeyHex = readHexField(decoded, 'SigningPubKey');
    const signatureHex = readHexField(decoded, 'Signature');
    const ledgerHash = readHexField(decoded, 'LedgerHash');
    const ledgerIndex = readUInt32Field(decoded, 'LedgerSequence');
    const flags = readUInt32Field(decoded, 'Flags');
    if (
        signingPubKeyHex === null ||
        signatureHex === null ||
        ledgerHash === null ||
        ledgerIndex === null ||
        flags === null
    ) {
        return Result.err(new XrplValidationVerifyError('undecodable', 'validation blob is missing required fields'));
    }

    const signingPayloadHex = validationSigningDataHex(decoded);
    if (signingPayloadHex === null) {
        return Result.err(new XrplValidationVerifyError('undecodable', 'failed to re-encode validation signing data'));
    }
    if (!verifySafely(signingPayloadHex, signatureHex, signingPubKeyHex)) {
        return Result.err(new XrplValidationVerifyError('signature_invalid', 'validation signature failed'));
    }

    const signingKey = validatorSigningKeyFromHex(signingPubKeyHex);
    if (Result.isError(signingKey)) {
        return Result.err(new XrplValidationVerifyError('undecodable', signingKey.error.message));
    }

    const full = (flags & FULL_VALIDATION_FLAG) === FULL_VALIDATION_FLAG;
    // Cross-check the authenticated blob against the JSON envelope: signature covers the blob only, so
    // a relayer editing the outer fields (divergent hash, forged full flag, swapped key) is rejected.
    if (
        signingKey.value !== raw.validationPublicKey ||
        ledgerIndex !== raw.ledgerIndex ||
        ledgerHash !== raw.ledgerHash.toUpperCase() ||
        full !== raw.full
    ) {
        return Result.err(new XrplValidationVerifyError('field_mismatch', 'validation blob disagrees with envelope'));
    }

    return Result.ok({
        signingPublicKey: signingKey.value,
        ledgerIndex,
        ledgerHash,
        full,
        signingTime: readUInt32Field(decoded, 'SigningTime'),
        // STValidation carries the amendment vote set as an optional STVector256; the codec renders each
        // entry as a 64-char upper-hex hash. rippled omits the whole field when the vote set is empty, so
        // an absent field decodes to null. A malformed decode (non-array, or non-string entries) is treated
        // as absent rather than throwing, matching the boundary-tolerant style of the other field readers.
        amendments: toStringArrayOrNull(decoded.Amendments),
        serverVersion: readUInt64HexField(decoded, 'ServerVersion'),
    });
}

function validationSigningDataHex(decoded: Record<string, unknown>): string | null {
    const unsigned = { ...decoded };
    delete unsigned.Signature;
    try {
        return `${VALIDATION_SIGNING_PREFIX_HEX}${encode(unsigned)}`;
    } catch {
        return null;
    }
}

// STValidation carries ServerVersion as an optional UInt64; the codec renders it as a 1..16 char
// upper-hex string. rippled omits the whole field when the validator signs no version, so an absent
// field is reported as null. A malformed value (non-string, or not 1..16 hex chars) is treated as
// absent rather than throwing, matching the boundary-tolerant style of the other field readers. The
// value is returned as canonical decimal text so parseXrplServerVersion stays the validation owner.
function readUInt64HexField(decoded: Record<string, unknown>, field: string): string | null {
    const value = decoded[field];
    if (typeof value !== 'string' || !/^[0-9a-fA-F]{1,16}$/.test(value)) {
        return null;
    }
    return BigInt(`0x${value}`).toString();
}

function readUInt32Field(decoded: Record<string, unknown>, field: string): number | null {
    const value = decoded[field];
    return typeof value === 'number' && Number.isInteger(value) && value >= 0 ? value : null;
}
