import {
    Result,
    type DecodedManifestObservation,
    type ValidatorMasterPublicKey,
    type ValidatorSigningPublicKey,
} from '@vhs-plus/domain';
import { decodeValidatorManifest, type ManifestDecodeReason } from './manifest.ts';
import { asRecord } from './value-parsers.ts';
import {
    classifyJsonRpcRootError,
    postJsonRpcRoot,
    type HttpRequester,
    type JsonRpcRequestBody,
    type JsonRpcRootError,
} from './rpc/rpc.ts';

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

/** Fetch and decode a public `manifest` RPC response for a master or signing key. */
export async function fetchManifestRpc(
    args: {
        readonly url: string;
        readonly publicKey: ValidatorMasterPublicKey | ValidatorSigningPublicKey;
        readonly timeoutMs: number;
        // Optional caller signal (observer shutdown) composed with the per-fetch timeout by the seam.
        readonly signal?: AbortSignal;
    },
    requester?: HttpRequester,
): Promise<Result<DecodedManifestObservation, ManifestRpcError>> {
    const response = await postJsonRpcRoot(args, manifestRequestBody(args.publicKey), requester);
    if (Result.isError(response)) {
        return Result.err(mapManifestTransportError(response.error));
    }

    const result = asRecord(response.value.result);
    const manifest = result?.manifest;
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
}

function manifestRequestBody(publicKey: ValidatorMasterPublicKey | ValidatorSigningPublicKey): JsonRpcRequestBody {
    return { method: 'manifest', params: [{ public_key: publicKey }] };
}

function mapManifestTransportError(error: JsonRpcRootError): ManifestRpcError {
    const { severity, message } = classifyJsonRpcRootError(error, 'manifest RPC response is too large');
    return new ManifestRpcError(severity === 'failed' ? 'manifest_rpc_failed' : 'manifest_rpc_invalid', message);
}

function manifestMatchesRequestedKey(
    publicKey: ValidatorMasterPublicKey | ValidatorSigningPublicKey,
    manifest: DecodedManifestObservation,
): boolean {
    return publicKey === manifest.masterKey || publicKey === manifest.signingKey;
}
