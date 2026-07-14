import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import { postJsonRpcRoot, type HttpRequester } from '../src/rpc/rpc.ts';
import { FakeHttpResponseBody, httpResponse, rawHttpResponse, requesterRouting } from './support/http.ts';

describe('postJsonRpcRoot', () => {
    it('posts a JSON body and parses an object root', async () => {
        const routed = requesterRouting({
            server_info: rawHttpResponse({ body: '{"result":{"status":"success"}}' }),
        });

        const result = await postJsonRpcRoot(
            { url: 'http://rpc.test', timeoutMs: 5000 },
            { method: 'server_info', params: [{}] },
            routed.requester,
        );

        expect(Result.isError(result)).toBe(false);
        if (!Result.isError(result)) {
            expect(result.value).toEqual({ result: { status: 'success' } });
        }
        expect(routed.calls.map((call) => call.body)).toEqual([{ method: 'server_info', params: [{}] }]);
    });

    it('returns request_failed without calling the requester when the caller signal is already aborted', async () => {
        const controller = new AbortController();
        controller.abort();
        const calls: string[] = [];
        const requester: HttpRequester = async (url) => {
            calls.push(url);
            return rawHttpResponse({ body: '{}' });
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
        const routed = requesterRouting({ ledger: rawHttpResponse({ body }) });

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
        const body = new FakeHttpResponseBody([Buffer.from('{"result":{}}', 'utf8')]);
        const routed = requesterRouting({ ledger: httpResponse({ body, contentLength: '1000001' }) });

        const result = await postJsonRpcRoot(
            { url: 'http://rpc.test', timeoutMs: 5000 },
            { method: 'ledger' },
            routed.requester,
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.kind).toBe('too_large');
        }
        expect(body.dumpCalls).toBe(1);
    });
});
