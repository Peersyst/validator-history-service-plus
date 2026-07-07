import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { describe, expect, it } from '@jest/globals';
import { Result, type ValidatorMasterPublicKey } from '@vhs-plus/domain';
import { validatorMasterKeyFromHex } from '../src/manifest.ts';
import { fetchManifestRpc } from '../src/manifest-rpc.ts';

const here = dirname(fileURLToPath(import.meta.url));
const rippleList = JSON.parse(readFileSync(join(here, 'fixtures/ripple-vl.json'), 'utf8')) as {
    blob: string;
};

interface ValidatorListBlob {
    readonly validators: readonly { readonly validation_public_key: string; readonly manifest: string }[];
}

interface TestServer {
    readonly url: string;
    close(): Promise<void>;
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

async function startRpcServer(body: unknown, statusCode: number = 200): Promise<TestServer> {
    const server = createServer((request, response) => {
        request.resume();
        response.writeHead(statusCode, { 'content-type': 'application/json' });
        response.end(JSON.stringify(body));
    });
    await new Promise<void>((resolve, reject) => {
        server.once('error', reject);
        server.listen(0, '127.0.0.1', () => {
            server.off('error', reject);
            resolve();
        });
    });
    const address = server.address();
    if (address === null || typeof address === 'string') {
        throw new Error('test server did not bind to TCP');
    }
    return {
        url: `http://127.0.0.1:${address.port}`,
        close: () =>
            new Promise<void>((resolve, reject) => {
                server.close((error) => {
                    if (error) {
                        reject(error);
                        return;
                    }
                    resolve();
                });
            }),
    };
}

describe('fetchManifestRpc', () => {
    it('rejects a response body above the byte bound without buffering it whole', async () => {
        // Just over the 1_000_000-byte cap: valid JSON, but hostile in size for a one-manifest RPC.
        const oversized = { result: { manifest: 'A'.repeat(1_000_001) } };
        const server = await startRpcServer(oversized);
        try {
            const result = await fetchManifestRpc({
                url: server.url,
                publicKey: aRequestedKey(),
                timeoutMs: 5000,
            });

            expect(Result.isError(result)).toBe(true);
            if (Result.isError(result)) {
                expect(result.error.reason).toBe('manifest_rpc_failed');
                expect(result.error.message).toBe('manifest RPC response is too large');
            }
        } finally {
            await server.close();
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
        const server = await startRpcServer({ result: { manifest: entry.manifest } });
        try {
            const result = await fetchManifestRpc({
                url: server.url,
                publicKey: requestedMasterKey.value,
                timeoutMs: 1000,
            });

            expect(Result.isError(result)).toBe(false);
            if (!Result.isError(result)) {
                // The decoded manifest keys on the same validator master key that was requested.
                expect(result.value.masterKey).toBe(requestedMasterKey.value);
                // Fixture entries are live, non-revocation manifests, so signing evidence is present.
                expect(result.value.signingKey).not.toBeNull();
                expect(result.value.revoked).toBe(false);
                // manifestHex is the canonical hex re-encoding used downstream as identity evidence.
                expect(result.value.manifestHex).not.toBeNull();
                expect(result.value.manifestHex.length).toBeGreaterThan(0);
            }
        } finally {
            await server.close();
        }
    });

    it('rejects a response whose result carries no manifest field', async () => {
        const server = await startRpcServer({ result: {} });
        try {
            const result = await fetchManifestRpc({
                url: server.url,
                publicKey: aRequestedKey(),
                timeoutMs: 1000,
            });

            expect(Result.isError(result)).toBe(true);
            if (Result.isError(result)) {
                expect(result.error.reason).toBe('manifest_rpc_not_found');
            }
        } finally {
            await server.close();
        }
    });

    it('rejects a body that is not a JSON object', async () => {
        // startRpcServer JSON-stringifies whatever it gets, so a plain string serializes to a JSON
        // string that parses back to a non-object and hits the "RPC response must be an object" branch.
        const server = await startRpcServer('not-an-object');
        try {
            const result = await fetchManifestRpc({
                url: server.url,
                publicKey: aRequestedKey(),
                timeoutMs: 1000,
            });

            expect(Result.isError(result)).toBe(true);
            if (Result.isError(result)) {
                expect(result.error.reason).toBe('manifest_rpc_invalid');
            }
        } finally {
            await server.close();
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
        const server = await startRpcServer({ result: { manifest: manifestEntry.manifest } });
        try {
            const result = await fetchManifestRpc({
                url: server.url,
                publicKey: requestedMasterKey.value,
                timeoutMs: 1000,
            });

            expect(Result.isError(result)).toBe(true);
            if (Result.isError(result)) {
                expect(result.error.reason).toBe('manifest_rpc_key_mismatch');
            }
        } finally {
            await server.close();
        }
    });
});
