import {
    MANIFEST_REVOCATION_SEQUENCE,
    parseManifestSequence,
    parsePublisherSigningPublicKey,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    Result,
    type DecodedManifestObservation,
    type ManifestSequence,
    type PublisherManifestObservation,
    type PublisherMasterPublicKey,
} from '@vhs-plus/domain';
import { decode, encode } from 'ripple-binary-codec';
import { encodeNodePublic } from 'ripple-address-codec';
import { verify } from 'ripple-keypairs';

const MANIFEST_SIGNING_PREFIX_HEX = '4D414E00';
const VALIDATOR_PUBLIC_KEY_HEX_BYTES = 33;
const VALIDATOR_PUBLIC_KEY_HEX_LENGTH = VALIDATOR_PUBLIC_KEY_HEX_BYTES * 2;

export type ManifestDecodeReason =
    | 'invalid_manifest_blob'
    | 'invalid_manifest_binary'
    | 'missing_public_key'
    | 'missing_sequence'
    | 'missing_signing_key'
    | 'manifest_revocation_shape_invalid'
    | 'invalid_public_key'
    | 'invalid_domain'
    | 'invalid_signature'
    | 'signature_verification_failed';

export class XrplManifestDecodeError extends Error {
    readonly reason: ManifestDecodeReason;

    constructor(reason: ManifestDecodeReason, message: string) {
        super(message);
        this.name = 'XrplManifestDecodeError';
        this.reason = reason;
    }
}

interface DecodedManifestFields {
    readonly manifestHex: string;
    readonly sequence: ManifestSequence;
    readonly publicKeyHex: string;
    readonly signingKeyHex: string | null;
    readonly domain: string | null;
    readonly revoked: boolean;
    readonly signatureHex: string | null;
    readonly masterSignatureHex: string;
    readonly signingDataHex: string;
}

/**
 * Decode a serialized validator manifest into typed validator master and signing keys. Signature
 * verification is on by default: a decoded manifest is identity evidence, so skipping verification
 * must be an explicit caller decision, never a forgotten option.
 */
export function decodeValidatorManifest(
    serializedManifest: string,
    opts: { readonly verifySignatures?: boolean } = {},
): Result<DecodedManifestObservation, XrplManifestDecodeError> {
    const fields = decodeManifestFields(serializedManifest);
    if (Result.isError(fields)) {
        return Result.err(fields.error);
    }
    if (opts.verifySignatures !== false) {
        const verified = verifyDecodedManifestFields(fields.value);
        if (Result.isError(verified)) {
            return Result.err(verified.error);
        }
    }

    const master = validatorMasterKeyFromHex(fields.value.publicKeyHex);
    if (Result.isError(master)) {
        return Result.err(master.error);
    }
    let signingKey = null;
    if (fields.value.signingKeyHex !== null) {
        const signing = validatorSigningKeyFromHex(fields.value.signingKeyHex);
        if (Result.isError(signing)) {
            return Result.err(signing.error);
        }
        signingKey = signing.value;
    }

    return Result.ok({
        masterKey: master.value,
        seq: fields.value.sequence,
        signingKey,
        domain: fields.value.domain,
        revoked: fields.value.revoked,
        manifestHex: fields.value.manifestHex,
    });
}

/** Decode and cryptographically verify a publisher manifest against the configured publisher master key. */
export function decodeVerifiedPublisherManifest(args: {
    readonly serializedManifest: string;
    readonly publisherPublicKey: PublisherMasterPublicKey;
    readonly observedAt: Date;
}): Result<PublisherManifestObservation, XrplManifestDecodeError> {
    const fields = decodeManifestFields(args.serializedManifest);
    if (Result.isError(fields)) {
        return Result.err(fields.error);
    }
    if (fields.value.publicKeyHex !== args.publisherPublicKey) {
        return Result.err(
            new XrplManifestDecodeError('invalid_public_key', 'publisher manifest public key does not match config'),
        );
    }
    const verified = verifyDecodedManifestFields(fields.value);
    if (Result.isError(verified)) {
        return Result.err(verified.error);
    }
    let signingKey = null;
    if (fields.value.signingKeyHex !== null) {
        const parsed = parsePublisherSigningPublicKey(fields.value.signingKeyHex);
        if (Result.isError(parsed)) {
            return Result.err(new XrplManifestDecodeError('invalid_public_key', parsed.error.message));
        }
        signingKey = parsed.value;
    }
    return Result.ok({
        publisherPublicKey: args.publisherPublicKey,
        seq: fields.value.sequence,
        observedAt: args.observedAt,
        signingKey,
        domain: fields.value.domain,
        revoked: fields.value.revoked,
        manifestHex: fields.value.manifestHex,
    });
}

/** Convert validator-list hex public key bytes to a canonical validator master key. */
export function validatorMasterKeyFromHex(hexPublicKey: string) {
    const bytes = validatorPublicKeyBytesFromHex(hexPublicKey);
    if (Result.isError(bytes)) {
        return Result.err(bytes.error);
    }
    try {
        const base58 = encodeNodePublic(bytes.value);
        const parsed = parseValidatorMasterPublicKey(base58);
        if (Result.isError(parsed)) {
            return Result.err(new XrplManifestDecodeError('invalid_public_key', parsed.error.message));
        }
        return Result.ok(parsed.value);
    } catch (cause: unknown) {
        return Result.err(new XrplManifestDecodeError('invalid_public_key', String(cause)));
    }
}

/** Convert validator-list hex public key bytes to a canonical validator signing key. */
export function validatorSigningKeyFromHex(hexPublicKey: string) {
    const bytes = validatorPublicKeyBytesFromHex(hexPublicKey);
    if (Result.isError(bytes)) {
        return Result.err(bytes.error);
    }
    try {
        const base58 = encodeNodePublic(bytes.value);
        const parsed = parseValidatorSigningPublicKey(base58);
        if (Result.isError(parsed)) {
            return Result.err(new XrplManifestDecodeError('invalid_public_key', parsed.error.message));
        }
        return Result.ok(parsed.value);
    } catch (cause: unknown) {
        return Result.err(new XrplManifestDecodeError('invalid_public_key', String(cause)));
    }
}

function validatorPublicKeyBytesFromHex(hexPublicKey: string): Result<Buffer, XrplManifestDecodeError> {
    if (!new RegExp(`^[0-9A-Fa-f]{${VALIDATOR_PUBLIC_KEY_HEX_LENGTH}}$`).test(hexPublicKey)) {
        return Result.err(
            new XrplManifestDecodeError('invalid_public_key', 'validator public key must be exactly 66 hex characters'),
        );
    }
    return Result.ok(Buffer.from(hexPublicKey, 'hex'));
}

function decodeManifestFields(serializedManifest: string): Result<DecodedManifestFields, XrplManifestDecodeError> {
    const manifestHex = serializedManifestToHex(serializedManifest);
    if (Result.isError(manifestHex)) {
        return Result.err(manifestHex.error);
    }

    let decoded: Record<string, unknown>;
    try {
        decoded = decode(manifestHex.value) as Record<string, unknown>;
    } catch (cause: unknown) {
        return Result.err(new XrplManifestDecodeError('invalid_manifest_binary', String(cause)));
    }

    const publicKeyHex = readHexField(decoded, 'PublicKey');
    if (publicKeyHex === null) {
        return Result.err(new XrplManifestDecodeError('missing_public_key', 'manifest is missing PublicKey'));
    }
    const seq = parseManifestSequence(decoded.Sequence);
    if (Result.isError(seq)) {
        return Result.err(new XrplManifestDecodeError('missing_sequence', seq.error.message));
    }
    const revoked = seq.value === MANIFEST_REVOCATION_SEQUENCE;
    const signingKeyHex = readHexField(decoded, 'SigningPubKey');
    const signatureHex = readHexField(decoded, 'Signature');
    const masterSignatureHex = readHexField(decoded, 'MasterSignature');
    if (masterSignatureHex === null) {
        return Result.err(new XrplManifestDecodeError('invalid_signature', 'manifest is missing MasterSignature'));
    }
    if (revoked && (signingKeyHex !== null || signatureHex !== null)) {
        return Result.err(
            new XrplManifestDecodeError(
                'manifest_revocation_shape_invalid',
                'revocation manifest must not carry a signing key or signing signature',
            ),
        );
    }
    if (!revoked && (signingKeyHex === null || signatureHex === null)) {
        return Result.err(
            new XrplManifestDecodeError('missing_signing_key', 'non-revocation manifest is missing signing evidence'),
        );
    }
    const domain = decodeDomain(decoded.Domain);
    if (domain === undefined) {
        return Result.err(new XrplManifestDecodeError('invalid_domain', 'manifest domain must be hex bytes'));
    }

    const signingDataHex = manifestSigningDataHex(decoded);
    if (signingDataHex === null) {
        return Result.err(new XrplManifestDecodeError('invalid_manifest_binary', 'failed to re-encode manifest'));
    }

    return Result.ok({
        manifestHex: manifestHex.value,
        sequence: seq.value,
        publicKeyHex,
        signingKeyHex,
        domain,
        revoked,
        signatureHex,
        masterSignatureHex,
        signingDataHex,
    });
}

function verifyDecodedManifestFields(fields: DecodedManifestFields): Result<void, XrplManifestDecodeError> {
    if (!fields.revoked && fields.signingKeyHex !== null && fields.signatureHex !== null) {
        if (!verifySafely(fields.signingDataHex, fields.signatureHex, fields.signingKeyHex)) {
            return Result.err(
                new XrplManifestDecodeError('signature_verification_failed', 'manifest signing-key signature failed'),
            );
        }
    }
    if (!verifySafely(fields.signingDataHex, fields.masterSignatureHex, fields.publicKeyHex)) {
        return Result.err(
            new XrplManifestDecodeError('signature_verification_failed', 'manifest master signature failed'),
        );
    }
    return Result.ok();
}

/** `ripple-keypairs.verify` throws on malformed signatures or keys; remote data must map to false. */
export function verifySafely(messageHex: string, signatureHex: string, publicKeyHex: string): boolean {
    try {
        return verify(messageHex, signatureHex, publicKeyHex);
    } catch {
        return false;
    }
}

function serializedManifestToHex(serializedManifest: string): Result<string, XrplManifestDecodeError> {
    const trimmed = serializedManifest.trim();
    if (trimmed.length === 0) {
        return Result.err(new XrplManifestDecodeError('invalid_manifest_blob', 'manifest is empty'));
    }
    if (/^[0-9A-Fa-f]+$/.test(trimmed) && trimmed.length % 2 === 0) {
        return Result.ok(trimmed.toUpperCase());
    }
    try {
        const bytes = Buffer.from(trimmed, 'base64');
        if (bytes.length === 0) {
            return Result.err(new XrplManifestDecodeError('invalid_manifest_blob', 'manifest has no bytes'));
        }
        return Result.ok(bytes.toString('hex').toUpperCase());
    } catch (cause: unknown) {
        return Result.err(new XrplManifestDecodeError('invalid_manifest_blob', String(cause)));
    }
}

function readHexField(decoded: Record<string, unknown>, field: string): string | null {
    const value = decoded[field];
    if (typeof value !== 'string') {
        return null;
    }
    const normalized = value.toUpperCase();
    return /^[0-9A-F]+$/.test(normalized) && normalized.length % 2 === 0 ? normalized : null;
}

function decodeDomain(value: unknown): string | null | undefined {
    if (value === undefined || value === null) {
        return null;
    }
    if (typeof value !== 'string') {
        return undefined;
    }
    if (!/^[0-9A-Fa-f]*$/.test(value) || value.length % 2 !== 0) {
        return undefined;
    }
    return Buffer.from(value, 'hex').toString('utf8');
}

function manifestSigningDataHex(decoded: Record<string, unknown>): string | null {
    const unsigned = { ...decoded };
    delete unsigned.Signature;
    delete unsigned.MasterSignature;
    try {
        return `${MANIFEST_SIGNING_PREFIX_HEX}${encode(unsigned)}`;
    } catch {
        return null;
    }
}
