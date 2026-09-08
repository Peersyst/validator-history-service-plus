import { createHash } from 'node:crypto';
import {
    parsePublisherMasterPublicKey,
    parseUnlListSequence,
    Result,
    type PublisherMasterPublicKey,
    type UnlProbeOutcome,
    type UnlSnapshotObservation,
} from '@vhs-plus/domain';
import { raceOperationWithSignal } from './abort.ts';
import { asRecord, parseJsonRecord, toNonEmptyStringOrNull } from './value-parsers.ts';
import {
    composeAbortSignalState,
    defaultRequester,
    validateAndReadBoundedResponseBody,
    type HttpRequester,
} from './response-body.ts';
import { rippleTimeToDate } from './time.ts';
import { validatorMasterKeyFromHex, verifySafely } from './keys.ts';
import { decodeValidatorManifest, decodeVerifiedPublisherManifest, type ManifestDecodeReason } from './manifest.ts';
import { XrplReasonError } from './reason-error.ts';

export type ValidatorListParseReason =
    | 'unl_json_invalid'
    | 'unl_publisher_key_mismatch'
    | 'unl_signature_invalid'
    | 'unsupported_version'
    | 'invalid_manifest_blob'
    | 'manifest_master_mismatch'
    | ManifestDecodeReason;

export class ValidatorListError extends XrplReasonError<ValidatorListParseReason> {}

export type ValidatorListFetchReason = Exclude<UnlProbeOutcome, 'success' | 'expiry' | 'store' | 'internal'>;

export class ValidatorListFetchError extends XrplReasonError<ValidatorListFetchReason> {
    constructor(reason: ValidatorListFetchReason, message: string, cause?: unknown) {
        super(reason, message);
        if (cause !== undefined) this.cause = cause;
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
    readonly signal?: AbortSignal;
}

// ML-DSA keys and embedded manifests can push a validator list past the former 1 MB limit.
const DEFAULT_MAX_BYTES = 10 * 1024 * 1024;

/** Fetch one HTTPS validator-list response from a configured public list site. */
export async function fetchAndParseValidatorList(
    opts: FetchValidatorListOptions,
    requester: HttpRequester = defaultRequester,
): Promise<Result<readonly ParsedUnlSnapshot[], ValidatorListFetchError>> {
    const abort = composeAbortSignalState(opts.timeoutMs, opts.signal);
    try {
        let response: Awaited<ReturnType<HttpRequester>>;
        try {
            const requested = await raceOperationWithSignal(
                requester(opts.uri, { method: 'GET', signal: abort.signal }),
                abort.signal,
            );
            if (requested.kind === 'aborted') {
                return abortResult(abort.source());
            }
            response = requested.value;
        } catch (cause: unknown) {
            const aborted = abort.source();
            if (aborted !== null) return abortResult(aborted);
            const reason = classifyRequestFailure(cause);
            return Result.err(new ValidatorListFetchError(reason, 'validator list request failed', cause));
        }

        const read = await raceOperationWithSignal(
            validateAndReadBoundedResponseBody(response, opts.maxBytes ?? DEFAULT_MAX_BYTES),
            abort.signal,
        );
        if (read.kind === 'aborted') {
            return abortResult(abort.source());
        }
        const body = read.value;
        if (body.kind === 'http_error') {
            return Result.err(new ValidatorListFetchError('http', `HTTP ${body.statusCode}`));
        }
        if (body.kind === 'too_large') {
            return Result.err(new ValidatorListFetchError('body', 'validator list response body exceeded the limit'));
        }
        if (body.kind === 'stream_error') {
            return Result.err(new ValidatorListFetchError('body', 'validator list response body failed', body.cause));
        }
        const parsed = parseValidatorListResponse({
            json: body.body.toString('utf8'),
            publisherName: opts.name,
            sourceUri: opts.uri,
            publisherPublicKey: opts.publisherPublicKey,
            acceptedAt: opts.acceptedAt,
        });
        if (Result.isError(parsed)) {
            return Result.err(
                new ValidatorListFetchError(mapVerificationReason(parsed.error.reason), parsed.error.message),
            );
        }
        return Result.ok(parsed.value);
    } finally {
        abort.dispose();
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

    const defaultPublisherManifest = toNonEmptyStringOrNull(top.value.manifest);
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
        const blob = toNonEmptyStringOrNull(top.value.blob);
        const signature = toNonEmptyStringOrNull(top.value.signature);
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
        const record = asRecord(entry);
        if (record === null) {
            return Result.err(new ValidatorListError('unl_json_invalid', 'blobs_v2 entry must be an object'));
        }
        const blob = toNonEmptyStringOrNull(record.blob);
        const signature = toNonEmptyStringOrNull(record.signature);
        if (blob === null || signature === null) {
            return Result.err(new ValidatorListError('unl_json_invalid', 'blobs_v2 entry requires blob and signature'));
        }
        const parsed = parseSignedBlob({
            blob,
            signature,
            version,
            publisherManifest: toNonEmptyStringOrNull(record.manifest) ?? defaultPublisherManifest,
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
    if (effectiveTime !== null && expirationTime <= effectiveTime) {
        return Result.err(
            new ValidatorListError('unl_json_invalid', 'validator-list expiration must be after effective'),
        );
    }
    // Freshness outcome (not an error): compared against the observer-supplied clock so the caller can
    // reject an already-expired list rather than persist stale membership.
    const expired = expirationTime.getTime() <= opts.args.acceptedAt.getTime();
    const entries = parseValidatorEntries(decodedBlob.value.validators);
    if (Result.isError(entries)) {
        return Result.err(entries.error);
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
            entries: entries.value,
        },
        expired,
    });
}

function parseValidatorEntries(validators: unknown): Result<UnlSnapshotObservation['entries'], ValidatorListError> {
    if (!Array.isArray(validators)) {
        return Result.err(new ValidatorListError('unl_json_invalid', 'validator-list validators must be an array'));
    }

    const entries: Array<UnlSnapshotObservation['entries'][number]> = [];
    for (const validatorEntry of validators) {
        const record = asRecord(validatorEntry);
        if (record === null) {
            return Result.err(new ValidatorListError('unl_json_invalid', 'validator entry must be an object'));
        }
        const validationPublicKey = toNonEmptyStringOrNull(record.validation_public_key);
        if (validationPublicKey === null) {
            return Result.err(new ValidatorListError('unl_json_invalid', 'validator entry requires a public key'));
        }
        const masterKey = validatorMasterKeyFromHex(validationPublicKey);
        if (Result.isError(masterKey)) {
            return Result.err(new ValidatorListError(masterKey.error.reason, masterKey.error.message));
        }
        // The entry manifest is optional on the wire (rippled requires only validation_public_key).
        // When present it must decode, verify its own signatures, and match the entry's master key.
        const manifest = toNonEmptyStringOrNull(record.manifest);
        if (manifest === null) {
            entries.push({ validatorMasterKey: masterKey.value, manifest: null });
            continue;
        }
        const decodedManifest = decodeValidatorManifest(manifest);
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
            manifest: decodedManifest.value,
        });
    }
    return Result.ok(entries);
}

function mapVerificationReason(reason: ValidatorListParseReason): 'parse' | 'crypto' {
    switch (reason) {
        case 'unl_json_invalid':
        case 'unsupported_version':
        case 'invalid_manifest_blob':
        case 'invalid_manifest_binary':
        case 'missing_public_key':
        case 'missing_sequence':
        case 'missing_signing_key':
        case 'manifest_revocation_shape_invalid':
        case 'invalid_domain':
            return 'parse';
        case 'unl_publisher_key_mismatch':
        case 'unl_signature_invalid':
        case 'manifest_master_mismatch':
        case 'invalid_public_key':
        case 'invalid_signature':
        case 'signature_verification_failed':
            return 'crypto';
        default: {
            const unhandledReason: never = reason;
            return unhandledReason;
        }
    }
}

function abortResult(
    source: ReturnType<ReturnType<typeof composeAbortSignalState>['source']>,
): Result<never, ValidatorListFetchError> {
    const reason = source === 'caller' ? 'cancel' : 'timeout';
    return Result.err(new ValidatorListFetchError(reason, `validator list ${reason}`));
}

const dnsErrorCodes = new Set(['ENOTFOUND', 'EAI_AGAIN']);
const timeoutErrorCodes = new Set(['ETIMEDOUT', 'UND_ERR_CONNECT_TIMEOUT', 'UND_ERR_HEADERS_TIMEOUT']);
const tlsErrorCodes = new Set([
    'CERT_HAS_EXPIRED',
    'DEPTH_ZERO_SELF_SIGNED_CERT',
    'ERR_TLS_CERT_ALTNAME_INVALID',
    'SELF_SIGNED_CERT_IN_CHAIN',
    'UNABLE_TO_GET_ISSUER_CERT_LOCALLY',
    'UNABLE_TO_VERIFY_LEAF_SIGNATURE',
]);

function classifyRequestFailure(cause: unknown): 'dns' | 'tls' | 'timeout' | 'transport' {
    const seen = new Set<object>();
    let current: unknown = cause;
    for (let depth = 0; depth < 8 && typeof current === 'object' && current !== null; depth += 1) {
        if (seen.has(current)) break;
        seen.add(current);
        const record = current as { readonly code?: unknown; readonly cause?: unknown };
        if (typeof record.code === 'string') {
            if (dnsErrorCodes.has(record.code)) return 'dns';
            if (timeoutErrorCodes.has(record.code)) return 'timeout';
            if (
                tlsErrorCodes.has(record.code) ||
                record.code.startsWith('ERR_TLS_') ||
                record.code.startsWith('ERR_SSL_')
            ) {
                return 'tls';
            }
        }
        current = record.cause;
    }
    return 'transport';
}

function parseJsonObject(json: string): Result<Record<string, unknown>, ValidatorListError> {
    const parsed = parseJsonRecord(json);
    switch (parsed.kind) {
        case 'ok':
            return Result.ok(parsed.record);
        case 'invalid_json':
            return Result.err(new ValidatorListError('unl_json_invalid', String(parsed.cause)));
        case 'non_object':
            return Result.err(new ValidatorListError('unl_json_invalid', 'JSON value must be an object'));
    }
}
