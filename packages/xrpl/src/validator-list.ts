import { createHash } from 'node:crypto';
import {
    parsePublisherMasterPublicKey,
    parseUnlListSequence,
    Result,
    type PublisherMasterPublicKey,
    type UnlSnapshotObservation,
} from '@vhs-plus/domain';
import { request } from 'undici';
import { dumpResponseBody, readBoundedResponseBody } from './response-body.ts';
import { rippleTimeToDate } from './time.ts';
import {
    decodeValidatorManifest,
    decodeVerifiedPublisherManifest,
    validatorMasterKeyFromHex,
    verifySafely,
    type ManifestDecodeReason,
} from './manifest.ts';

export type ValidatorListParseReason =
    | 'unl_fetch_failed'
    | 'unl_json_invalid'
    | 'unl_publisher_key_mismatch'
    | 'unl_signature_invalid'
    | 'unsupported_version'
    | 'invalid_manifest_blob'
    | 'manifest_master_mismatch'
    | ManifestDecodeReason;

export class ValidatorListError extends Error {
    readonly reason: ValidatorListParseReason;

    constructor(reason: ValidatorListParseReason, message: string) {
        super(message);
        this.name = 'ValidatorListError';
        this.reason = reason;
    }
}

export interface ValidatorListPublisherConfig {
    readonly name: string | null;
    readonly uri: string;
    readonly publisherPublicKey: PublisherMasterPublicKey;
}

/**
 * One decoded, verified validator-list blob plus whether it was already expired at observer fetch
 * time. Expiration is surfaced as a distinct outcome (not an error) so the caller can reject an
 * expired list instead of persisting stale membership. The comparison uses the observer-supplied
 * `acceptedAt` clock, never a wire timestamp: a list is expired when `expiration <= acceptedAt`.
 */
export interface ParsedUnlSnapshot {
    readonly snapshot: UnlSnapshotObservation;
    readonly expired: boolean;
}

export interface FetchValidatorListOptions extends ValidatorListPublisherConfig {
    readonly timeoutMs: number;
    readonly maxBytes?: number;
    readonly acceptedAt: Date;
}

const DEFAULT_MAX_BYTES = 1_000_000;

/** Fetch one HTTPS validator-list response from a configured public list site. */
export async function fetchAndParseValidatorList(
    opts: FetchValidatorListOptions,
): Promise<Result<readonly ParsedUnlSnapshot[], ValidatorListError>> {
    try {
        const response = await request(opts.uri, {
            method: 'GET',
            signal: AbortSignal.timeout(opts.timeoutMs),
        });
        if (response.statusCode < 200 || response.statusCode >= 300) {
            await dumpResponseBody(response.body);
            return Result.err(new ValidatorListError('unl_fetch_failed', `HTTP ${response.statusCode}`));
        }
        const contentLength = response.headers['content-length'];
        const maxBytes = opts.maxBytes ?? DEFAULT_MAX_BYTES;
        if (typeof contentLength === 'string' && Number(contentLength) > maxBytes) {
            await dumpResponseBody(response.body);
            return Result.err(new ValidatorListError('unl_fetch_failed', 'validator list response is too large'));
        }
        const body = await readBoundedResponseBody(response.body, maxBytes);
        if (Result.isError(body)) {
            return Result.err(
                body.error.kind === 'too_large'
                    ? new ValidatorListError('unl_fetch_failed', 'validator list response is too large')
                    : new ValidatorListError('unl_fetch_failed', String(body.error.cause)),
            );
        }
        return parseValidatorListResponse({
            json: body.value.toString('utf8'),
            publisherName: opts.name,
            sourceUri: opts.uri,
            publisherPublicKey: opts.publisherPublicKey,
            acceptedAt: opts.acceptedAt,
        });
    } catch (cause: unknown) {
        return Result.err(new ValidatorListError('unl_fetch_failed', String(cause)));
    }
}

/** Parse, decode, and verify one validator-list JSON response without network IO. */
export function parseValidatorListResponse(args: {
    readonly json: string;
    readonly publisherName: string | null;
    readonly sourceUri: string;
    readonly publisherPublicKey: PublisherMasterPublicKey;
    readonly acceptedAt: Date;
}): Result<readonly ParsedUnlSnapshot[], ValidatorListError> {
    const top = parseJsonObject(args.json);
    if (Result.isError(top)) {
        return Result.err(top.error);
    }
    const responsePublisher = parsePublisherMasterPublicKey(top.value.public_key);
    if (Result.isError(responsePublisher) || responsePublisher.value !== args.publisherPublicKey) {
        return Result.err(new ValidatorListError('unl_publisher_key_mismatch', 'validator-list public_key mismatch'));
    }
    const version = top.value.version;
    if (version !== 1 && version !== 2) {
        return Result.err(new ValidatorListError('unsupported_version', 'validator-list version must be 1 or 2'));
    }

    const defaultPublisherManifest = requireString(top.value.manifest);
    if (defaultPublisherManifest === null) {
        return Result.err(
            new ValidatorListError('invalid_manifest_blob', 'validator-list is missing publisher manifest'),
        );
    }

    const snapshots: ParsedUnlSnapshot[] = [];
    if (version === 1) {
        if (top.value.blobs_v2 !== undefined) {
            return Result.err(new ValidatorListError('unl_json_invalid', 'version 1 list must not include blobs_v2'));
        }
        const blob = requireString(top.value.blob);
        const signature = requireString(top.value.signature);
        if (blob === null || signature === null) {
            return Result.err(new ValidatorListError('unl_json_invalid', 'version 1 list requires blob and signature'));
        }
        const parsed = parseSignedBlob({
            blob,
            signature,
            version,
            publisherManifest: defaultPublisherManifest,
            args,
        });
        if (Result.isError(parsed)) {
            return Result.err(parsed.error);
        }
        snapshots.push(parsed.value);
        return Result.ok(snapshots);
    }

    if (top.value.blob !== undefined || top.value.signature !== undefined) {
        return Result.err(new ValidatorListError('unl_json_invalid', 'version 2 list must not include top-level blob'));
    }
    // Intentionally `blobs_v2` with an underscore: rippled reads and writes jss::blobs_v2, while the
    // XLS-0045 spec text says "blobs-v2". The parser follows rippled. The hyphen spelling is detected
    // explicitly so a publisher switching to it produces a self-explanatory diagnostic, not a generic
    // shape error.
    if (top.value.blobs_v2 === undefined && top.value['blobs-v2'] !== undefined) {
        return Result.err(
            new ValidatorListError(
                'unl_json_invalid',
                'list uses the XLS-0045 hyphen spelling blobs-v2; this parser follows rippled and expects blobs_v2',
            ),
        );
    }
    if (!Array.isArray(top.value.blobs_v2) || top.value.blobs_v2.length === 0 || top.value.blobs_v2.length > 5) {
        return Result.err(
            new ValidatorListError('unl_json_invalid', 'version 2 list requires one to five blobs_v2 entries'),
        );
    }
    for (const entry of top.value.blobs_v2) {
        if (!isRecord(entry)) {
            return Result.err(new ValidatorListError('unl_json_invalid', 'blobs_v2 entry must be an object'));
        }
        const blob = requireString(entry.blob);
        const signature = requireString(entry.signature);
        if (blob === null || signature === null) {
            return Result.err(new ValidatorListError('unl_json_invalid', 'blobs_v2 entry requires blob and signature'));
        }
        const parsed = parseSignedBlob({
            blob,
            signature,
            version,
            publisherManifest: requireString(entry.manifest) ?? defaultPublisherManifest,
            args,
        });
        if (Result.isError(parsed)) {
            return Result.err(parsed.error);
        }
        snapshots.push(parsed.value);
    }
    return Result.ok(snapshots);
}

function parseSignedBlob(opts: {
    readonly blob: string;
    readonly signature: string;
    readonly version: 1 | 2;
    readonly publisherManifest: string;
    readonly args: {
        readonly publisherName: string | null;
        readonly sourceUri: string;
        readonly publisherPublicKey: PublisherMasterPublicKey;
        readonly acceptedAt: Date;
    };
}): Result<ParsedUnlSnapshot, ValidatorListError> {
    const publisherManifest = decodeVerifiedPublisherManifest({
        serializedManifest: opts.publisherManifest,
        publisherPublicKey: opts.args.publisherPublicKey,
        observedAt: opts.args.acceptedAt,
    });
    if (Result.isError(publisherManifest)) {
        return Result.err(new ValidatorListError(publisherManifest.error.reason, publisherManifest.error.message));
    }
    if (publisherManifest.value.revoked || publisherManifest.value.signingKey === null) {
        return Result.err(new ValidatorListError('unl_signature_invalid', 'publisher manifest is revoked'));
    }

    const blobBytes = Buffer.from(opts.blob, 'base64');
    const signatureHex = opts.signature.toUpperCase();
    if (!verifySafely(blobBytes.toString('hex').toUpperCase(), signatureHex, publisherManifest.value.signingKey)) {
        return Result.err(new ValidatorListError('unl_signature_invalid', 'validator-list signature failed'));
    }

    const decodedBlob = parseJsonObject(blobBytes.toString('utf8'));
    if (Result.isError(decodedBlob)) {
        return Result.err(decodedBlob.error);
    }
    const sequence = parseUnlListSequence(decodedBlob.value.sequence);
    if (Result.isError(sequence)) {
        return Result.err(new ValidatorListError('unl_json_invalid', sequence.error.message));
    }
    if (typeof decodedBlob.value.expiration !== 'number' || !Number.isInteger(decodedBlob.value.expiration)) {
        return Result.err(new ValidatorListError('unl_json_invalid', 'validator-list expiration must be an integer'));
    }
    let effectiveTime = null;
    if (decodedBlob.value.effective !== undefined) {
        if (typeof decodedBlob.value.effective !== 'number' || !Number.isInteger(decodedBlob.value.effective)) {
            return Result.err(
                new ValidatorListError('unl_json_invalid', 'validator-list effective must be an integer'),
            );
        }
        effectiveTime = rippleTimeToDate(decodedBlob.value.effective);
    }
    const expirationTime = rippleTimeToDate(decodedBlob.value.expiration);
    // Structural check: a list whose window is inverted is malformed and rejected outright.
    if (effectiveTime !== null && expirationTime <= effectiveTime) {
        return Result.err(
            new ValidatorListError('unl_json_invalid', 'validator-list expiration must be after effective'),
        );
    }
    // Freshness outcome (not an error): compared against the observer-supplied clock so the caller can
    // reject an already-expired list rather than persist stale membership.
    const expired = expirationTime.getTime() <= opts.args.acceptedAt.getTime();
    if (!Array.isArray(decodedBlob.value.validators)) {
        return Result.err(new ValidatorListError('unl_json_invalid', 'validator-list validators must be an array'));
    }

    const entries = [];
    for (const validatorEntry of decodedBlob.value.validators) {
        if (!isRecord(validatorEntry)) {
            return Result.err(new ValidatorListError('unl_json_invalid', 'validator entry must be an object'));
        }
        const validationPublicKey = requireString(validatorEntry.validation_public_key);
        if (validationPublicKey === null) {
            return Result.err(new ValidatorListError('unl_json_invalid', 'validator entry requires a public key'));
        }
        const masterKey = validatorMasterKeyFromHex(validationPublicKey);
        if (Result.isError(masterKey)) {
            return Result.err(new ValidatorListError(masterKey.error.reason, masterKey.error.message));
        }
        // The entry manifest is optional on the wire (rippled requires only validation_public_key).
        // When present it must decode, verify its own signatures, and match the entry's master key.
        const manifest = requireString(validatorEntry.manifest);
        if (manifest === null) {
            entries.push({ validatorMasterKey: masterKey.value, validatorManifestSeq: null, manifest: null });
            continue;
        }
        const decodedManifest = decodeValidatorManifest(manifest, { verifySignatures: true });
        if (Result.isError(decodedManifest)) {
            return Result.err(new ValidatorListError(decodedManifest.error.reason, decodedManifest.error.message));
        }
        if (decodedManifest.value.masterKey !== masterKey.value) {
            return Result.err(
                new ValidatorListError('manifest_master_mismatch', 'validator manifest PublicKey does not match entry'),
            );
        }
        entries.push({
            validatorMasterKey: masterKey.value,
            validatorManifestSeq: decodedManifest.value.seq,
            manifest: decodedManifest.value,
        });
    }

    return Result.ok({
        snapshot: {
            publisherPublicKey: opts.args.publisherPublicKey,
            publisherName: opts.args.publisherName,
            sourceUri: opts.args.sourceUri,
            listSequence: sequence.value,
            version: opts.version,
            effectiveTime,
            expirationTime,
            acceptedAt: opts.args.acceptedAt,
            blob: opts.blob,
            blobSha256: createHash('sha256').update(blobBytes).digest('hex').toUpperCase(),
            signature: signatureHex,
            publisherManifest: publisherManifest.value,
            entries,
        },
        expired,
    });
}

function parseJsonObject(json: string): Result<Record<string, unknown>, ValidatorListError> {
    try {
        const parsed: unknown = JSON.parse(json);
        if (!isRecord(parsed)) {
            return Result.err(new ValidatorListError('unl_json_invalid', 'JSON value must be an object'));
        }
        return Result.ok(parsed);
    } catch (cause: unknown) {
        return Result.err(new ValidatorListError('unl_json_invalid', String(cause)));
    }
}

function isRecord(value: unknown): value is Record<string, unknown> {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function requireString(value: unknown): string | null {
    return typeof value === 'string' && value.length > 0 ? value : null;
}
