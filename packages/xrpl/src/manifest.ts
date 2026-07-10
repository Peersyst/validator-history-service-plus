import {
    classifyManifestSequence,
    MANIFEST_REVOCATION_SEQUENCE,
    parseManifestSequence,
    parsePublisherSigningPublicKey,
    Result,
    type DecodedManifestObservation,
    type ManifestSequence,
    type PublisherManifestObservation,
    type PublisherMasterPublicKey,
} from '@vhs-plus/domain';
import { decode, encode } from 'ripple-binary-codec';
import { validatorMasterKeyFromHex, validatorSigningKeyFromHex, verifySafely } from './keys.ts';
import { readHexField } from './value-parsers.ts';

const MANIFEST_SIGNING_PREFIX_HEX = '4D414E00';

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
 * Decode and verify a serialized validator manifest into typed validator master and signing keys.
 * A decoded manifest is identity evidence, so this API never returns unverified data.
 */
export function decodeValidatorManifest(
    serializedManifest: string,
): Result<DecodedManifestObservation, XrplManifestDecodeError> {
    const fields = decodeManifestFields(serializedManifest);
    if (Result.isError(fields)) {
        return Result.err(fields.error);
    }
    const verified = verifyDecodedManifestFields(fields.value);
    if (Result.isError(verified)) {
        return Result.err(verified.error);
    }

    const master = validatorMasterKeyFromHex(fields.value.publicKeyHex);
    if (Result.isError(master)) {
        return Result.err(new XrplManifestDecodeError(master.error.reason, master.error.message));
    }
    let signingKey = null;
    if (fields.value.signingKeyHex !== null) {
        const signing = validatorSigningKeyFromHex(fields.value.signingKeyHex);
        if (Result.isError(signing)) {
            return Result.err(new XrplManifestDecodeError(signing.error.reason, signing.error.message));
        }
        signingKey = signing.value;
    }

    const sequence = classifyManifestSequence(fields.value.sequence);
    const common = {
        evidence: 'verified' as const,
        masterKey: master.value,
        domain: fields.value.domain,
        manifestHex: fields.value.manifestHex,
    };
    return sequence.revoked
        ? Result.ok({ ...common, seq: sequence.seq, signingKey: null, revoked: true })
        : Result.ok({ ...common, seq: sequence.seq, signingKey: signingKey!, revoked: false });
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
