import { EventEmitter } from 'node:events';
import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import { collectPublicRpcResponses, postJsonRpcRoot, type HttpRequester } from '../src/rpc/rpc.ts';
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

describe('collectPublicRpcResponses', () => {
    it('collects every URL result by default', async () => {
        const calls: string[] = [];
        const fetch = async (args: { readonly url: string; readonly timeoutMs: number; readonly signal?: AbortSignal }) => {
            calls.push(`${args.url}:${args.timeoutMs}:${args.signal instanceof AbortSignal}`);
            return args.url === 'https://one.example' ? Result.err(new Error('failed')) : Result.ok(args.url);
        };
        const signal = new AbortController().signal;

        const result = await collectPublicRpcResponses({
            urls: ['https://one.example', 'https://two.example'],
            timeoutMs: 2500,
            signal,
            fetch,
        });

        expect(result.kind).toBe('completed');
        expect(calls).toEqual(['https://one.example:2500:true', 'https://two.example:2500:true']);
        expect(result.attempts.map((attempt) => attempt.url)).toEqual(['https://one.example', 'https://two.example']);
        const [first, second] = result.attempts;
        if (first === undefined || second === undefined) {
            throw new Error('expected two attempts');
        }
        expect(Result.isError(first.result)).toBe(true);
        expect(Result.isError(second.result)).toBe(false);
    });

    it('stops after the first successful response when requested', async () => {
        const calls: string[] = [];
        const fetch = async (args: { readonly url: string; readonly timeoutMs: number; readonly signal?: AbortSignal }) => {
            calls.push(args.url);
            return args.url === 'https://one.example' ? Result.err(new Error('failed')) : Result.ok(args.url);
        };

        const result = await collectPublicRpcResponses({
            urls: ['https://one.example', 'https://two.example', 'https://three.example'],
            timeoutMs: 2500,
            signal: new AbortController().signal,
            fetch,
            stopAfterFirstSuccess: true,
        });

        expect(result.kind).toBe('completed');
        expect(calls).toEqual(['https://one.example', 'https://two.example']);
        expect(result.attempts.map((attempt) => attempt.url)).toEqual(['https://one.example', 'https://two.example']);
    });

    it('returns aborted without starting another URL when the caller signal aborts', async () => {
        const controller = new AbortController();
        const calls: string[] = [];
        const fetch = async (args: { readonly url: string; readonly timeoutMs: number; readonly signal?: AbortSignal }) => {
            calls.push(args.url);
            controller.abort();
            return Result.err(new Error('failed'));
        };

        const result = await collectPublicRpcResponses({
            urls: ['https://one.example', 'https://two.example'],
            timeoutMs: 2500,
            signal: controller.signal,
            fetch,
        });

        expect(result).toEqual({ kind: 'aborted', attempts: [] });
        expect(calls).toEqual(['https://one.example']);
    });
});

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
