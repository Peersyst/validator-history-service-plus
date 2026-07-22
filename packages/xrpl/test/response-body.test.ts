import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import {
    composeAbortSignalState,
    validateAndReadBoundedResponseBody,
    readBoundedResponseBody,
} from '../src/response-body.ts';
import { FakeHttpResponseBody, asHttpResponseBody, httpResponse } from './support/http.ts';

function manualBody(): FakeHttpResponseBody {
    return new FakeHttpResponseBody([], { autoPump: false });
}

describe('readBoundedResponseBody', () => {
    it('buffers a body within the byte limit and resolves ok', async () => {
        const body = manualBody();
        const pending = readBoundedResponseBody(asHttpResponseBody(body), 16);
        expect(body.resumeCalls).toBe(1);
        body.emit('data', Buffer.from('hello'));
        body.emit('end');
        const result = await pending;
        if (Result.isError(result)) {
            throw result.error;
        }
        expect(result.value.toString()).toBe('hello');
    });

    it('aborts and drains the socket once the body exceeds the byte limit', async () => {
        const body = manualBody();
        const pending = readBoundedResponseBody(asHttpResponseBody(body), 8);
        body.emit('data', Buffer.alloc(9, 1));
        const result = await pending;

        expect(Result.isError(result)).toBe(true);
        if (!Result.isError(result)) {
            throw new Error('expected too_large');
        }
        expect(result.error).toEqual({ kind: 'too_large' });
        // The over-limit path pauses the stream and drains the rest of the socket.
        expect(body.pauseCalls).toBe(1);
        expect(body.dumpCalls).toBe(1);
    });

    it('settles with a stream_error carrying the cause when the body errors', async () => {
        const body = manualBody();
        const pending = readBoundedResponseBody(asHttpResponseBody(body), 16);
        const cause = new Error('socket hang up');
        body.emit('error', cause);
        const result = await pending;

        expect(Result.isError(result)).toBe(true);
        if (!Result.isError(result)) {
            throw new Error('expected stream_error');
        }
        expect(result.error).toEqual({ kind: 'stream_error', cause });
    });

    it('keeps the first settlement when a late end follows a stream error (settled-once guard)', async () => {
        const body = manualBody();
        const pending = readBoundedResponseBody(asHttpResponseBody(body), 16);
        const cause = new Error('reset by peer');
        body.emit('error', cause); // settles stream_error and removes the listeners
        // cleanup removed the 'end' listener, so a late end is ignored and cannot re-settle to ok.
        expect(() => body.emit('end')).not.toThrow();
        const result = await pending;

        expect(Result.isError(result)).toBe(true);
        if (!Result.isError(result)) {
            throw new Error('expected stream_error to win');
        }
        expect(result.error).toEqual({ kind: 'stream_error', cause });
    });
});

describe('validateAndReadBoundedResponseBody', () => {
    it('buffers a within-bound 2xx body and returns it', async () => {
        const body = manualBody();
        const pending = validateAndReadBoundedResponseBody(httpResponse({ body }), 16);
        body.emit('data', Buffer.from('hi'));
        body.emit('end');

        const result = await pending;
        expect(result).toEqual({ kind: 'ok', body: Buffer.from('hi') });
    });

    it('reports a non-2xx status and drains the body without reading it', async () => {
        const body = manualBody();
        const result = await validateAndReadBoundedResponseBody(httpResponse({ statusCode: 503, body }), 16);

        expect(result).toEqual({ kind: 'http_error', statusCode: 503 });
        expect(body.dumpCalls).toBe(1);
        // A non-2xx body is drained, never resumed for buffering.
        expect(body.resumeCalls).toBe(0);
    });

    it('rejects an over-cap body announced by content-length before buffering it', async () => {
        const body = manualBody();
        const result = await validateAndReadBoundedResponseBody(httpResponse({ body, contentLength: '100' }), 16);

        expect(result).toEqual({ kind: 'too_large' });
        expect(body.dumpCalls).toBe(1);
        expect(body.resumeCalls).toBe(0);
    });

    it('surfaces a failed response-body dump instead of swallowing it', async () => {
        const cause = new Error('dump failed');
        const body = new FakeHttpResponseBody([], { autoPump: false, dumpError: cause });
        const result = await validateAndReadBoundedResponseBody(httpResponse({ statusCode: 503, body }), 16);

        expect(result).toEqual({ kind: 'stream_error', cause });
        expect(body.dumpCalls).toBe(1);
    });

    it('rejects a streamed body that exceeds the byte bound', async () => {
        const body = manualBody();
        const pending = validateAndReadBoundedResponseBody(httpResponse({ body }), 8);
        body.emit('data', Buffer.alloc(9, 1));

        const result = await pending;
        expect(result).toEqual({ kind: 'too_large' });
        expect(body.dumpCalls).toBe(1);
    });

    it('surfaces a stream error with its cause', async () => {
        const body = manualBody();
        const pending = validateAndReadBoundedResponseBody(httpResponse({ body }), 16);
        const cause = new Error('socket hang up');
        body.emit('error', cause);

        const result = await pending;
        expect(result).toEqual({ kind: 'stream_error', cause });
    });
});

describe('composeAbortSignalState', () => {
    it('gives an already-signalled caller priority and otherwise freezes the first observed source', async () => {
        const alreadyCancelled = new AbortController();
        alreadyCancelled.abort();
        const preAborted = composeAbortSignalState(1, alreadyCancelled.signal);
        expect(preAborted.signal.aborted).toBe(true);
        expect(preAborted.source()).toBe('caller');
        preAborted.dispose();

        const callerFirstController = new AbortController();
        const callerFirst = composeAbortSignalState(100, callerFirstController.signal);
        callerFirstController.abort();
        expect(callerFirst.source()).toBe('caller');
        callerFirst.dispose();

        const timeoutFirstController = new AbortController();
        const timeoutFirst = composeAbortSignalState(1, timeoutFirstController.signal);
        await new Promise<void>((resolve) => setTimeout(resolve, 5));
        timeoutFirstController.abort();
        expect(timeoutFirst.source()).toBe('timeout');
        timeoutFirst.dispose();
    });
});
