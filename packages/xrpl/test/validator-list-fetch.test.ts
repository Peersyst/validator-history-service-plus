import { EventEmitter } from 'node:events';
import { describe, expect, it } from '@jest/globals';
import { parsePublisherMasterPublicKey, Result } from '@vhs-plus/domain';
import { fetchAndParseValidatorList } from '../src/validator-list.ts';
import type { BoundedHttpResponse, HttpRequester, HttpResponseBody } from '../src/response-body.ts';

const publisherPublicKey = (() => {
    const parsed = parsePublisherMasterPublicKey('ED2677ABFFD1B33AC6FBC3062B71F1E8397C1505E1C42C64D11AD1B28FF73F4734');
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
})();

// Minimal stand-in for an undici response body: a paused EventEmitter that pumps its chunks once the
// reader resumes it, and records the drain (`dump`) calls the bounded-fetch path makes on rejection.
class FakeBody extends EventEmitter {
    dumpCalls = 0;
    dumpStartedAfterChunks: number | null = null;

    private cursor = 0;
    private paused = true;
    private pumping = false;

    constructor(
        private readonly chunks: readonly Buffer[],
        private readonly opts: { readonly dumpError?: Error } = {},
    ) {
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
        this.dumpStartedAfterChunks = this.cursor;
        if (this.opts.dumpError !== undefined) {
            throw this.opts.dumpError;
        }
        while (this.cursor < this.chunks.length) {
            this.cursor += 1;
            await Promise.resolve();
        }
    }

    private async pump(): Promise<void> {
        if (this.pumping) {
            return;
        }
        this.pumping = true;
        while (!this.paused && this.cursor < this.chunks.length) {
            const chunk = this.chunks[this.cursor];
            this.cursor += 1;
            this.emit('data', chunk);
            await Promise.resolve();
        }
        if (!this.paused && this.cursor >= this.chunks.length) {
            this.emit('end');
        }
        this.pumping = false;
    }
}

function responseFor(args: {
    readonly body: FakeBody;
    readonly contentLength?: string;
    readonly statusCode?: number;
}): BoundedHttpResponse {
    return {
        statusCode: args.statusCode ?? 200,
        headers: args.contentLength === undefined ? {} : { 'content-length': args.contentLength },
        body: args.body as unknown as HttpResponseBody,
    };
}

function requesterReturning(response: BoundedHttpResponse): HttpRequester {
    return async () => response;
}

async function fetchList(maxBytes: number, requester: HttpRequester) {
    return fetchAndParseValidatorList(
        {
            name: null,
            uri: 'https://example.test/validators.json',
            publisherPublicKey,
            timeoutMs: 1000,
            maxBytes,
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        },
        requester,
    );
}

function expectTooLarge(result: Awaited<ReturnType<typeof fetchList>>) {
    expect(Result.isError(result)).toBe(true);
    if (Result.isError(result)) {
        expect(result.error.reason).toBe('unl_fetch_failed');
        expect(result.error.message).toBe('validator list response is too large');
    }
}

describe('fetchAndParseValidatorList body bounds', () => {
    it('dumps a response whose content-length is above the byte limit', async () => {
        const body = new FakeBody([Buffer.from('{"too":"large"}')]);
        const result = await fetchList(16, requesterReturning(responseFor({ body, contentLength: '17' })));

        expectTooLarge(result);
        expect(body.dumpCalls).toBe(1);
        expect(body.dumpStartedAfterChunks).toBe(0);
    });

    it('rejects a response without content-length before buffering the whole oversized body', async () => {
        const chunks = Array.from({ length: 50 }, () => Buffer.alloc(4));
        const body = new FakeBody(chunks);
        const result = await fetchList(4, requesterReturning(responseFor({ body })));

        expectTooLarge(result);
        expect(body.dumpCalls).toBe(1);
        expect(body.dumpStartedAfterChunks).toBe(2);
    });

    it('keeps the too-large error when cleanup after overflow fails', async () => {
        const body = new FakeBody([Buffer.alloc(4), Buffer.alloc(4)], { dumpError: new Error('cleanup failed') });
        const result = await fetchList(4, requesterReturning(responseFor({ body })));

        expectTooLarge(result);
        expect(body.dumpCalls).toBe(1);
    });

    it('maps a non-2xx status to a fetch failure carrying the status code', async () => {
        const body = new FakeBody([]);
        const result = await fetchList(16, requesterReturning(responseFor({ body, statusCode: 503 })));

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('unl_fetch_failed');
            expect(result.error.message).toBe('HTTP 503');
        }
        // The non-2xx body is drained rather than parsed.
        expect(body.dumpCalls).toBe(1);
    });

    it('composes the caller signal with the per-fetch timeout so shutdown can cancel the request', async () => {
        const controller = new AbortController();
        let captured: AbortSignal | undefined;
        const requester: HttpRequester = async (_url, options) => {
            captured = options.signal;
            return responseFor({ body: new FakeBody([]), statusCode: 503 });
        };

        await fetchAndParseValidatorList(
            {
                name: null,
                uri: 'https://example.test/validators.json',
                publisherPublicKey,
                timeoutMs: 1000,
                acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
                signal: controller.signal,
            },
            requester,
        );

        expect(captured).toBeInstanceOf(AbortSignal);
        expect(captured?.aborted).toBe(false);
        // Aborting the caller signal aborts the composite the request was given.
        controller.abort();
        expect(captured?.aborted).toBe(true);
    });
});
