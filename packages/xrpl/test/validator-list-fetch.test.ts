import { EventEmitter } from 'node:events';
import { describe, expect, it, jest } from '@jest/globals';
import { parsePublisherMasterPublicKey, Result } from '@vhs-plus/domain';
import type { Dispatcher } from 'undici';

const request = jest.fn<(url: string, options?: unknown) => Promise<Dispatcher.ResponseData>>();

jest.unstable_mockModule('undici', () => ({ request }));

const { fetchAndParseValidatorList } = await import('../src/validator-list.ts');

const publisherPublicKey = (() => {
    const parsed = parsePublisherMasterPublicKey('ED2677ABFFD1B33AC6FBC3062B71F1E8397C1505E1C42C64D11AD1B28FF73F4734');
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
})();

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

function mockValidatorListResponse(args: {
    readonly body: FakeBody;
    readonly contentLength?: string;
    readonly statusCode?: number;
}) {
    request.mockResolvedValueOnce({
        statusCode: args.statusCode ?? 200,
        statusText: 'OK',
        headers: args.contentLength === undefined ? {} : { 'content-length': args.contentLength },
        body: args.body as unknown as Dispatcher.ResponseData['body'],
        trailers: {},
        opaque: null,
        context: {},
    });
}

async function fetchList(maxBytes: number) {
    return fetchAndParseValidatorList({
        name: null,
        uri: 'https://example.test/validators.json',
        publisherPublicKey,
        timeoutMs: 1000,
        maxBytes,
        acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
    });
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
        mockValidatorListResponse({ body, contentLength: '17' });

        const result = await fetchList(16);

        expectTooLarge(result);
        expect(body.dumpCalls).toBe(1);
        expect(body.dumpStartedAfterChunks).toBe(0);
    });

    it('rejects a response without content-length before buffering the whole oversized body', async () => {
        const chunks = Array.from({ length: 50 }, () => Buffer.alloc(4));
        const body = new FakeBody(chunks);
        mockValidatorListResponse({ body });

        const result = await fetchList(4);

        expectTooLarge(result);
        expect(body.dumpCalls).toBe(1);
        expect(body.dumpStartedAfterChunks).toBe(2);
    });

    it('keeps the too-large error when cleanup after overflow fails', async () => {
        const body = new FakeBody([Buffer.alloc(4), Buffer.alloc(4)], { dumpError: new Error('cleanup failed') });
        mockValidatorListResponse({ body });

        const result = await fetchList(4);

        expectTooLarge(result);
        expect(body.dumpCalls).toBe(1);
    });
});
