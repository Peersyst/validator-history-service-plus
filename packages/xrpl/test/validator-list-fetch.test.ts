import { describe, expect, it } from '@jest/globals';
import { parsePublisherMasterPublicKey, Result } from '@vhs-plus/domain';
import type { HttpRequester } from '../src/response-body.ts';
import { fetchAndParseValidatorList, type ValidatorListFetchReason } from '../src/validator-list.ts';
import { FakeHttpResponseBody as FakeBody, httpResponse as responseFor, requesterReturning } from './support/http.ts';

const publisherPublicKey = (() => {
    const parsed = parsePublisherMasterPublicKey('ED2677ABFFD1B33AC6FBC3062B71F1E8397C1505E1C42C64D11AD1B28FF73F4734');
    if (Result.isError(parsed)) throw parsed.error;
    return parsed.value;
})();

function fetchList(
    requester: HttpRequester,
    options: { readonly maxBytes?: number; readonly timeoutMs?: number; readonly signal?: AbortSignal } = {},
) {
    return fetchAndParseValidatorList(
        {
            name: null,
            uri: 'https://example.test/validators.json',
            publisherPublicKey,
            timeoutMs: options.timeoutMs ?? 1_000,
            maxBytes: options.maxBytes ?? 1_000,
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
            ...(options.signal === undefined ? {} : { signal: options.signal }),
        },
        requester,
    );
}

async function expectReason(promise: ReturnType<typeof fetchList>, expected: ValidatorListFetchReason): Promise<void> {
    const result = await promise;
    expect(Result.isError(result)).toBe(true);
    if (Result.isError(result)) expect(result.error.reason).toBe(expected);
}

function requestFailure(cause: unknown): HttpRequester {
    return async () => {
        throw cause;
    };
}

function codedError(code: string, message = 'misleading human message'): Error & { code: string } {
    return Object.assign(new Error(message), { code });
}

describe('fetchAndParseValidatorList closed outcomes', () => {
    it('classifies non-2xx as http after draining the body', async () => {
        const body = new FakeBody([]);
        await expectReason(fetchList(requesterReturning(responseFor({ body, statusCode: 503 }))), 'http');
        expect(body.dumpCalls).toBe(1);
    });

    it('classifies announced and streamed oversize responses as body', async () => {
        const announced = new FakeBody([Buffer.from('too large')]);
        await expectReason(
            fetchList(requesterReturning(responseFor({ body: announced, contentLength: '17' })), { maxBytes: 16 }),
            'body',
        );
        expect(announced.dumpCalls).toBe(1);
        expect(announced.dumpStartedAfterChunks).toBe(0);

        const streamed = new FakeBody(Array.from({ length: 50 }, () => Buffer.alloc(4)));
        await expectReason(fetchList(requesterReturning(responseFor({ body: streamed })), { maxBytes: 4 }), 'body');
        expect(streamed.dumpCalls).toBe(1);
        expect(streamed.dumpStartedAfterChunks).toBe(2);
    });

    it('allows larger lists to reach verification but retains a bounded default body size', async () => {
        const options = {
            name: null,
            uri: 'https://publisher.example/vl.json',
            publisherPublicKey,
            timeoutMs: 1000,
            acceptedAt: new Date('2026-09-08T00:00:00Z'),
        };
        const body = new FakeBody([Buffer.from(`${' '.repeat(1_000_000)}{"public_key":"invalid"}`)]);
        await expectReason(fetchAndParseValidatorList(options, requesterReturning(responseFor({ body }))), 'crypto');
        const oversized = new FakeBody([]);
        await expectReason(
            fetchAndParseValidatorList(
                options,
                requesterReturning(
                    responseFor({
                        body: oversized,
                        contentLength: String(10 * 1024 * 1024 + 1),
                    }),
                ),
            ),
            'body',
        );
        expect(oversized.dumpCalls).toBe(1);
    });

    it('classifies failed cleanup and body stream failures as body', async () => {
        const failedDump = new FakeBody([Buffer.alloc(4), Buffer.alloc(4)], {
            dumpError: new Error('cleanup failed'),
        });
        await expectReason(fetchList(requesterReturning(responseFor({ body: failedDump })), { maxBytes: 4 }), 'body');

        const failedStream = new FakeBody([], { autoPump: false });
        const failed = fetchList(requesterReturning(responseFor({ body: failedStream })));
        await new Promise<void>((resolve) => setImmediate(resolve));
        failedStream.emit('error', codedError('UND_ERR_BODY_TIMEOUT'));
        await expectReason(failed, 'body');
    });

    it.each([
        ['ENOTFOUND', 'dns'],
        ['EAI_AGAIN', 'dns'],
        ['ERR_TLS_CERT_ALTNAME_INVALID', 'tls'],
        ['CERT_HAS_EXPIRED', 'tls'],
        ['ERR_SSL_WRONG_VERSION_NUMBER', 'tls'],
        ['ETIMEDOUT', 'timeout'],
        ['UND_ERR_CONNECT_TIMEOUT', 'timeout'],
        ['UND_ERR_HEADERS_TIMEOUT', 'timeout'],
        ['ECONNRESET', 'transport'],
    ] as const)('classifies request code %s as %s', async (code, reason) => {
        await expectReason(fetchList(requestFailure(codedError(code))), reason);
    });

    it('walks nested causes without using misleading message text', async () => {
        const nested = codedError('ENOTFOUND', 'certificate expired timeout');
        const outer = Object.assign(new Error('TLS DNS timeout words only'), { cause: nested });
        await expectReason(fetchList(requestFailure(outer)), 'dns');

        await expectReason(fetchList(requestFailure(new Error('ENOTFOUND ERR_TLS_CERT_ALTNAME_INVALID'))), 'transport');
    });

    it('bounds and cycle-proofs cause traversal', async () => {
        const cyclic: { code: string; cause?: unknown } = { code: 'UNKNOWN' };
        cyclic.cause = cyclic;
        await expectReason(fetchList(requestFailure(cyclic)), 'transport');

        let nested: unknown = codedError('ENOTFOUND');
        for (let index = 0; index < 9; index += 1) nested = { code: 'UNKNOWN', cause: nested };
        await expectReason(fetchList(requestFailure(nested)), 'transport');
    });

    it('maps parser and verification failures through the exhaustive adapter boundary', async () => {
        const invalidJson = new FakeBody([Buffer.from('{')]);
        await expectReason(fetchList(requesterReturning(responseFor({ body: invalidJson }))), 'parse');

        const wrongPublisher = new FakeBody([Buffer.from('{"public_key":"invalid"}')]);
        await expectReason(fetchList(requesterReturning(responseFor({ body: wrongPublisher }))), 'crypto');
    });

    it('gives an already-signalled caller cancellation precedence', async () => {
        const controller = new AbortController();
        controller.abort(new Error('shutdown'));
        let captured: AbortSignal | undefined;
        const requester: HttpRequester = async (_url, options) => {
            captured = options.signal;
            return new Promise(() => undefined);
        };

        await expectReason(fetchList(requester, { signal: controller.signal, timeoutMs: 5 }), 'cancel');
        expect(captured?.aborted).toBe(true);
    });

    it('freezes the first observed caller or timeout signal', async () => {
        const never: HttpRequester = async () => new Promise(() => undefined);

        const callerFirst = new AbortController();
        setTimeout(() => callerFirst.abort(), 1);
        await expectReason(fetchList(never, { signal: callerFirst.signal, timeoutMs: 100 }), 'cancel');

        const timeoutFirst = new AbortController();
        setTimeout(() => timeoutFirst.abort(), 100);
        await expectReason(fetchList(never, { signal: timeoutFirst.signal, timeoutMs: 1 }), 'timeout');
    });

    it('times out a body that never settles and observes its late completion', async () => {
        const body = new FakeBody([], { autoPump: false });
        await expectReason(fetchList(requesterReturning(responseFor({ body })), { timeoutMs: 1 }), 'timeout');
        body.emit('end');
        await new Promise<void>((resolve) => setImmediate(resolve));
    });
});
