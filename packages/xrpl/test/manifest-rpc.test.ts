import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { describe, expect, it } from '@jest/globals';
import { Result, type ValidatorMasterPublicKey } from '@vhs-plus/domain';
import { validatorMasterKeyFromHex } from '../src/keys.ts';
import { fetchManifestRpc } from '../src/manifest-rpc.ts';
import type { HttpRequester } from '../src/response-body.ts';
import { jsonHttpResponse as responseFor, requesterReturning } from './support/http.ts';

const here = dirname(fileURLToPath(import.meta.url));
const rippleList = JSON.parse(readFileSync(join(here, 'fixtures/ripple-vl.json'), 'utf8')) as {
    blob: string;
};

interface ValidatorListBlob {
    readonly validators: readonly { readonly validation_public_key: string; readonly manifest: string }[];
}

function rippleValidators(): ValidatorListBlob['validators'] {
    const blob = JSON.parse(Buffer.from(rippleList.blob, 'base64').toString('utf8')) as ValidatorListBlob;
    return blob.validators;
}

// A canonical branded master key for cases whose outcome is fixed before the requested-key check runs.
function aRequestedKey(): ValidatorMasterPublicKey {
    const entry = rippleValidators()[0];
    if (entry === undefined) {
        throw new Error('fixture needs at least one validator');
    }
    const key = validatorMasterKeyFromHex(entry.validation_public_key);
    if (Result.isError(key)) {
        throw key.error;
    }
    return key.value;
}

describe('fetchManifestRpc', () => {
    it('rejects a streamed body above the byte bound without buffering it whole', async () => {
        // Just over the 1_000_000-byte cap: valid JSON, but hostile in size for a one-manifest RPC.
        const oversized = { result: { manifest: 'A'.repeat(1_000_001) } };
        const result = await fetchManifestRpc(
            { url: 'http://rpc.test', publicKey: aRequestedKey(), timeoutMs: 5000 },
            requesterReturning(responseFor({ body: oversized })),
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('manifest_rpc_failed');
            expect(result.error.message).toBe('manifest RPC response is too large');
        }
    });

    it('rejects an over-cap body announced by content-length before buffering it', async () => {
        // A tiny body, but a content-length header claiming it exceeds the cap: the precheck must
        // reject it up front. Without the precheck the small body would parse and fail elsewhere.
        const response = responseFor({ body: { result: {} }, contentLength: '1000001' });
        const result = await fetchManifestRpc(
            { url: 'http://rpc.test', publicKey: aRequestedKey(), timeoutMs: 5000 },
            requesterReturning(response),
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('manifest_rpc_failed');
            expect(result.error.message).toBe('manifest RPC response is too large');
        }
    });

    it('maps a non-2xx status to an rpc failure carrying the status code', async () => {
        const result = await fetchManifestRpc(
            { url: 'http://rpc.test', publicKey: aRequestedKey(), timeoutMs: 5000 },
            requesterReturning(responseFor({ body: { error: 'boom' }, statusCode: 500 })),
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('manifest_rpc_failed');
            expect(result.error.message).toBe('HTTP 500');
        }
    });

    it('decodes and returns a manifest that belongs to the requested key', async () => {
        const validators = rippleValidators();
        const entry = validators[0];
        if (entry === undefined) {
            throw new Error('fixture needs at least one validator');
        }
        const requestedMasterKey = validatorMasterKeyFromHex(entry.validation_public_key);
        if (Result.isError(requestedMasterKey)) {
            throw requestedMasterKey.error;
        }
        const result = await fetchManifestRpc(
            { url: 'http://rpc.test', publicKey: requestedMasterKey.value, timeoutMs: 1000 },
            requesterReturning(responseFor({ body: { result: { manifest: entry.manifest } } })),
        );

        expect(Result.isError(result)).toBe(false);
        if (!Result.isError(result)) {
            expect(result.value.masterKey).toBe(requestedMasterKey.value);
            expect(result.value.signingKey).not.toBeNull();
            expect(result.value.revoked).toBe(false);
            // manifestHex is the canonical hex re-encoding used downstream as identity evidence.
            expect(result.value.manifestHex).not.toBeNull();
            expect(result.value.manifestHex.length).toBeGreaterThan(0);
        }
    });

    it('rejects a response whose result carries no manifest field', async () => {
        const result = await fetchManifestRpc(
            { url: 'http://rpc.test', publicKey: aRequestedKey(), timeoutMs: 1000 },
            requesterReturning(responseFor({ body: { result: {} } })),
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('manifest_rpc_not_found');
        }
    });

    it('rejects a body that is not a JSON object', async () => {
        // A plain string serializes to a JSON string that parses back to a non-object and hits the
        // "RPC response must be an object" branch.
        const result = await fetchManifestRpc(
            { url: 'http://rpc.test', publicKey: aRequestedKey(), timeoutMs: 1000 },
            requesterReturning(responseFor({ body: 'not-an-object' })),
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('manifest_rpc_invalid');
        }
    });

    it('rejects a valid manifest that does not belong to the requested key', async () => {
        const validators = rippleValidators();
        const manifestEntry = validators[0];
        const requestedEntry = validators[1];
        if (manifestEntry === undefined || requestedEntry === undefined) {
            throw new Error('fixture needs at least two validators');
        }
        const requestedMasterKey = validatorMasterKeyFromHex(requestedEntry.validation_public_key);
        if (Result.isError(requestedMasterKey)) {
            throw requestedMasterKey.error;
        }
        const result = await fetchManifestRpc(
            { url: 'http://rpc.test', publicKey: requestedMasterKey.value, timeoutMs: 1000 },
            requesterReturning(responseFor({ body: { result: { manifest: manifestEntry.manifest } } })),
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('manifest_rpc_key_mismatch');
        }
    });

    it('composes the caller signal with the per-fetch timeout so shutdown can cancel the request', async () => {
        const controller = new AbortController();
        let captured: AbortSignal | undefined;
        const requester: HttpRequester = async (_url, options) => {
            captured = options.signal;
            return responseFor({ body: { error: 'boom' }, statusCode: 500 });
        };

        await fetchManifestRpc(
            { url: 'http://rpc.test', publicKey: aRequestedKey(), timeoutMs: 1000, signal: controller.signal },
            requester,
        );

        expect(captured).toBeInstanceOf(AbortSignal);
        expect(captured?.aborted).toBe(false);
        controller.abort();
        expect(captured?.aborted).toBe(true);
    });
});
