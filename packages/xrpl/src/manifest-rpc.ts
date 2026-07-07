import {
    Result,
    type DecodedManifestObservation,
    type ValidatorMasterPublicKey,
    type ValidatorSigningPublicKey,
} from '@vhs-plus/domain';
import { request } from 'undici';
import { decodeValidatorManifest, type ManifestDecodeReason } from './manifest.ts';
import { dumpResponseBody, readBoundedResponseBody } from './response-body.ts';
import { asRecord } from './value-parsers.ts';

export type ManifestRpcReason =
    | 'manifest_rpc_failed'
    | 'manifest_rpc_not_found'
    | 'manifest_rpc_invalid'
    | 'manifest_rpc_key_mismatch'
    | ManifestDecodeReason;

export class ManifestRpcError extends Error {
    readonly reason: ManifestRpcReason;

    constructor(reason: ManifestRpcReason, message: string) {
        super(message);
        this.name = 'ManifestRpcError';
        this.reason = reason;
    }
}

// A manifest RPC response carries one small manifest; anything near this bound is hostile.
const MAX_RESPONSE_BYTES = 1_000_000;

/** Fetch and decode a public `manifest` RPC response for a master or signing key. */
export async function fetchManifestRpc(args: {
    readonly url: string;
    readonly publicKey: ValidatorMasterPublicKey | ValidatorSigningPublicKey;
    readonly timeoutMs: number;
}): Promise<Result<DecodedManifestObservation, ManifestRpcError>> {
    try {
        const response = await request(args.url, {
            method: 'POST',
            body: JSON.stringify({ method: 'manifest', params: [{ public_key: args.publicKey }] }),
            headers: { 'content-type': 'application/json' },
            signal: AbortSignal.timeout(args.timeoutMs),
        });
        if (response.statusCode < 200 || response.statusCode >= 300) {
            await dumpResponseBody(response.body);
            return Result.err(new ManifestRpcError('manifest_rpc_failed', `HTTP ${response.statusCode}`));
        }
        const body = await readBoundedResponseBody(response.body, MAX_RESPONSE_BYTES);
        if (Result.isError(body)) {
            return Result.err(
                body.error.kind === 'too_large'
                    ? new ManifestRpcError('manifest_rpc_failed', 'manifest RPC response is too large')
                    : new ManifestRpcError('manifest_rpc_failed', String(body.error.cause)),
            );
        }
        const parsed = parseRpcJson(body.value.toString('utf8'));
        if (Result.isError(parsed)) {
            return Result.err(parsed.error);
        }
        const manifest = parsed.value.result?.manifest;
        if (typeof manifest !== 'string') {
            return Result.err(new ManifestRpcError('manifest_rpc_not_found', 'manifest RPC returned no manifest'));
        }
        const decoded = decodeValidatorManifest(manifest, { verifySignatures: true });
        if (Result.isError(decoded)) {
            return Result.err(new ManifestRpcError(decoded.error.reason, decoded.error.message));
        }
        if (!manifestMatchesRequestedKey(args.publicKey, decoded.value)) {
            return Result.err(
                new ManifestRpcError('manifest_rpc_key_mismatch', 'manifest RPC returned a manifest for another key'),
            );
        }
        return Result.ok(decoded.value);
    } catch (cause: unknown) {
        return Result.err(new ManifestRpcError('manifest_rpc_failed', String(cause)));
    }
}

function manifestMatchesRequestedKey(
    publicKey: ValidatorMasterPublicKey | ValidatorSigningPublicKey,
    manifest: DecodedManifestObservation,
): boolean {
    return publicKey === manifest.masterKey || publicKey === manifest.signingKey;
}

function parseRpcJson(json: string): Result<{ readonly result?: { readonly manifest?: unknown } }, ManifestRpcError> {
    try {
        const parsed = asRecord(JSON.parse(json));
        if (parsed === null) {
            return Result.err(new ManifestRpcError('manifest_rpc_invalid', 'RPC response must be an object'));
        }
        return Result.ok(parsed as { readonly result?: { readonly manifest?: unknown } });
    } catch (cause: unknown) {
        return Result.err(new ManifestRpcError('manifest_rpc_invalid', String(cause)));
    }
}
