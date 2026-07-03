import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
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
                publicKey: 'irrelevant',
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
