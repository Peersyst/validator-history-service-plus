import { EventEmitter } from 'node:events';
import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import { postJsonRpcRoot, type HttpRequester } from '../src/rpc/rpc.ts';
import type { BoundedHttpResponse, HttpResponseBody } from '../src/response-body.ts';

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
        if (this.emitted || this.paused) {
            return;
        }
        this.emitted = true;
        if (this.chunk !== null) {
            this.emit('data', this.chunk);
            await Promise.resolve();
        }
        this.emit('end');
    }
}

function rawResponse(body: string, contentLength?: string): BoundedHttpResponse {
    return {
        statusCode: 200,
        headers: contentLength === undefined ? {} : { 'content-length': contentLength },
        body: new FakeBody(Buffer.from(body, 'utf8')) as unknown as HttpResponseBody,
    };
}

function requesterReturning(response: BoundedHttpResponse): {
    readonly requester: HttpRequester;
    readonly bodies: string[];
} {
    const bodies: string[] = [];
    return {
        requester: async (_url, options) => {
            bodies.push(options.body ?? '');
            return response;
        },
        bodies,
    };
}

describe('postJsonRpcRoot', () => {
    it('posts a JSON body and parses an object root', async () => {
        const routed = requesterReturning(rawResponse('{"result":{"status":"success"}}'));

        const result = await postJsonRpcRoot(
            { url: 'http://rpc.test', timeoutMs: 5000 },
            { method: 'server_info', params: [{}] },
            routed.requester,
        );

        expect(Result.isError(result)).toBe(false);
        if (!Result.isError(result)) {
            expect(result.value).toEqual({ result: { status: 'success' } });
        }
        expect(routed.bodies).toEqual([JSON.stringify({ method: 'server_info', params: [{}] })]);
    });

    it('returns request_failed without calling the requester when the caller signal is already aborted', async () => {
        const controller = new AbortController();
        controller.abort();
        const calls: string[] = [];
        const requester: HttpRequester = async (url) => {
            calls.push(url);
            return rawResponse('{}');
        };

        const result = await postJsonRpcRoot(
            { url: 'http://rpc.test', timeoutMs: 5000, signal: controller.signal },
            { method: 'ledger' },
            requester,
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.kind).toBe('request_failed');
        }
        expect(calls).toEqual([]);
    });

    it.each([
        { name: 'malformed JSON', body: '{', kind: 'invalid_json' },
        { name: 'non-object root', body: '[]', kind: 'non_object' },
    ])('maps $name to parser error data', async ({ body, kind }) => {
        const routed = requesterReturning(rawResponse(body));

        const result = await postJsonRpcRoot(
            { url: 'http://rpc.test', timeoutMs: 5000 },
            { method: 'ledger' },
            routed.requester,
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.kind).toBe(kind);
        }
    });

    it('returns too_large for an announced over-limit response body', async () => {
        const response = rawResponse('{"result":{}}', '1000001');
        const routed = requesterReturning(response);

        const result = await postJsonRpcRoot(
            { url: 'http://rpc.test', timeoutMs: 5000 },
            { method: 'ledger' },
            routed.requester,
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.kind).toBe('too_large');
        }
        expect((response.body as unknown as FakeBody).dumpCalls).toBe(1);
    });
});
