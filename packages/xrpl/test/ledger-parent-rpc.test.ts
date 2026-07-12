import { EventEmitter } from 'node:events';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from '@jest/globals';
import { Result, ledgerHashToString, parseLedgerHash, parseLedgerIndex } from '@vhs-plus/domain';
import { fetchLedgerParentRpc, type LedgerParentRpcReason } from '../src/rpc/ledger-parent.ts';
import type { BoundedHttpResponse, HttpRequester, HttpResponseBody } from '../src/response-body.ts';
import { asRecord } from '../src/value-parsers.ts';

// Reuses the captured validated ledger header, which carries `parent_hash`. The exact-hash lookup here
// pins the ledger by that captured hash and index.
const here = dirname(fileURLToPath(import.meta.url));
const capturedLedger = JSON.parse(readFileSync(join(here, 'fixtures/ledger-validated.json'), 'utf8')) as Record<
    string,
    unknown
>;

const REQUESTED_HASH = '83D4361CCD6C5DFB6A9CB6E064572CDE431D886D2FEFEE9E96FE2DDA31566284';
const REQUESTED_INDEX = 105433827;
const EXPECTED_PARENT = 'E72FB8D94F0A6ED6D0E2694899ED32917AEA7D91708911DA50227C5F971942E2';

class FakeBody extends EventEmitter {
    dumpCalls = 0;
    private emitted = false;
    private paused = true;

    constructor(private readonly chunk: Buffer | null) {
        super();
    }

    resume(): this {
        this.paused = false;
        void this.pump();
        return this;
    }

    pause(): this {
        this.paused = true;
        return this;
    }

    async dump(): Promise<void> {
        this.dumpCalls += 1;
    }

    private async pump(): Promise<void> {
        if (this.emitted || this.paused) return;
        this.emitted = true;
        if (this.chunk !== null) this.emit('data', this.chunk);
        this.emit('end');
    }
}

function rawResponse(body: string, statusCode = 200, contentLength?: string): BoundedHttpResponse {
    return {
        statusCode,
        headers: contentLength === undefined ? {} : { 'content-length': contentLength },
        body: new FakeBody(Buffer.from(body, 'utf8')) as unknown as HttpResponseBody,
    };
}

function responseFor(body: unknown, statusCode = 200, contentLength?: string): BoundedHttpResponse {
    return rawResponse(JSON.stringify(body), statusCode, contentLength);
}

function cloneJson<T>(value: T): T {
    return JSON.parse(JSON.stringify(value)) as T;
}

function resultOf(body: Record<string, unknown>): Record<string, unknown> {
    const result = asRecord(body.result);
    if (result === null) throw new Error('fixture result must be an object');
    return result;
}

function ledgerOf(body: Record<string, unknown>): Record<string, unknown> {
    const ledger = asRecord(resultOf(body).ledger);
    if (ledger === null) throw new Error('fixture ledger must be an object');
    return ledger;
}

function validBody(): Record<string, unknown> {
    return cloneJson(capturedLedger);
}

function requestedHash() {
    const parsed = parseLedgerHash(REQUESTED_HASH);
    if (Result.isError(parsed)) throw parsed.error;
    return parsed.value;
}

function requestedIndex() {
    const parsed = parseLedgerIndex(REQUESTED_INDEX);
    if (Result.isError(parsed)) throw parsed.error;
    return parsed.value;
}

async function fetchBody(body: unknown, requesterOverride?: HttpRequester) {
    return fetchLedgerParentRpc(
        { url: 'https://archive.test', ledgerIndex: requestedIndex(), ledgerHash: requestedHash(), timeoutMs: 5_000 },
        requesterOverride ?? (async () => responseFor(body)),
    );
}

async function expectReason(body: unknown, reason: LedgerParentRpcReason): Promise<void> {
    const result = await fetchBody(body);
    expect(Result.isError(result)).toBe(true);
    if (Result.isError(result)) expect(result.error.reason).toBe(reason);
}

describe('fetchLedgerParentRpc', () => {
    it('returns the canonical parent hash from a valid exact-hash response', async () => {
        const result = await fetchBody(validBody());

        expect(Result.isError(result)).toBe(false);
        if (!Result.isError(result)) {
            expect(ledgerHashToString(result.value.parentHash)).toBe(EXPECTED_PARENT);
            expect(ledgerHashToString(result.value.ledgerHash)).toBe(REQUESTED_HASH);
        }
    });

    it('requests the exact ledger by hash and does not request transactions', async () => {
        let requestBody: unknown;
        const requester: HttpRequester = async (_url, options) => {
            requestBody = JSON.parse(options.body ?? 'null') as unknown;
            return responseFor(validBody());
        };

        await fetchBody(validBody(), requester);

        expect(requestBody).toEqual({
            method: 'ledger',
            params: [{ ledger_hash: REQUESTED_HASH, transactions: false, expand: false }],
        });
    });

    it.each([
        {
            name: 'RPC error',
            reason: 'rpc_error',
            mutate: (body: Record<string, unknown>) => {
                resultOf(body).error = 'lgrNotFound';
            },
        },
        {
            name: 'missing validated=true',
            reason: 'unvalidated',
            mutate: (body: Record<string, unknown>) => {
                delete resultOf(body).validated;
            },
        },
        {
            name: 'explicit unvalidated result',
            reason: 'unvalidated',
            mutate: (body: Record<string, unknown>) => {
                resultOf(body).validated = false;
            },
        },
        {
            name: 'wrong top-level ledger hash',
            reason: 'wrong_ledger_hash',
            mutate: (body: Record<string, unknown>) => {
                resultOf(body).ledger_hash = 'B'.repeat(64);
            },
        },
        {
            name: 'malformed top-level ledger hash',
            reason: 'wrong_ledger_hash',
            mutate: (body: Record<string, unknown>) => {
                resultOf(body).ledger_hash = 'not-a-hash';
            },
        },
        {
            name: 'wrong nested ledger hash',
            reason: 'wrong_ledger_hash',
            mutate: (body: Record<string, unknown>) => {
                ledgerOf(body).ledger_hash = 'B'.repeat(64);
            },
        },
        {
            name: 'wrong top-level ledger index',
            reason: 'wrong_ledger_index',
            mutate: (body: Record<string, unknown>) => {
                resultOf(body).ledger_index = REQUESTED_INDEX - 1;
            },
        },
        {
            name: 'wrong nested ledger index',
            reason: 'wrong_ledger_index',
            mutate: (body: Record<string, unknown>) => {
                ledgerOf(body).ledger_index = String(REQUESTED_INDEX - 1);
            },
        },
        {
            name: 'missing ledger object',
            reason: 'missing_ledger',
            mutate: (body: Record<string, unknown>) => {
                delete resultOf(body).ledger;
            },
        },
        {
            name: 'missing parent hash',
            reason: 'invalid_parent_hash',
            mutate: (body: Record<string, unknown>) => {
                delete ledgerOf(body).parent_hash;
            },
        },
        {
            name: 'malformed parent hash',
            reason: 'invalid_parent_hash',
            mutate: (body: Record<string, unknown>) => {
                ledgerOf(body).parent_hash = 'not-a-hash';
            },
        },
    ] as const)('rejects $name with a stable reason', async ({ reason, mutate }) => {
        const body = validBody();
        mutate(body);
        await expectReason(body, reason);
    });

    it('rejects malformed JSON and oversized responses with stable reasons', async () => {
        const malformed = await fetchBody({}, async () => rawResponse('{'));
        expect(Result.isError(malformed) && malformed.error.reason).toBe('response_invalid');

        const oversized = await fetchBody({}, async () => responseFor({}, 200, '1000001'));
        expect(Result.isError(oversized) && oversized.error.reason).toBe('response_too_large');
    });

    it('maps HTTP failure and requester abort to stable transport reasons', async () => {
        const http = await fetchBody({}, async () => responseFor({}, 503));
        expect(Result.isError(http) && http.error.reason).toBe('request_failed');

        const aborted = await fetchBody({}, async () => {
            throw new DOMException('timed out', 'AbortError');
        });
        expect(Result.isError(aborted) && aborted.error.reason).toBe('aborted');
    });

    it('maps caller abort without invoking the requester', async () => {
        const controller = new AbortController();
        controller.abort();
        let called = false;

        const result = await fetchLedgerParentRpc(
            {
                url: 'https://archive.test',
                ledgerIndex: requestedIndex(),
                ledgerHash: requestedHash(),
                timeoutMs: 5_000,
                signal: controller.signal,
            },
            async () => {
                called = true;
                return responseFor(validBody());
            },
        );

        expect(Result.isError(result) && result.error.reason).toBe('aborted');
        expect(called).toBe(false);
    });
});
