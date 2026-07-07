import { EventEmitter } from 'node:events';
import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import {
    fetchBoundedBody,
    readBoundedResponseBody,
    type BoundedHttpResponse,
    type HttpResponseBody,
} from '../src/response-body.ts';

// Minimal stand-in for an undici response body: an EventEmitter that also records the flow-control
// and drain calls readBoundedResponseBody makes. Events are emitted by the test after the reader has
// attached its listeners (the Promise executor runs synchronously on call).
class FakeBody extends EventEmitter {
    paused = false;
    resumed = false;
    dumpCount = 0;

    pause(): void {
        this.paused = true;
    }

    resume(): void {
        this.resumed = true;
    }

    async dump(): Promise<void> {
        this.dumpCount++;
    }
}

function asBody(body: FakeBody): HttpResponseBody {
    return body as unknown as HttpResponseBody;
}

describe('readBoundedResponseBody', () => {
    it('buffers a body within the byte limit and resolves ok', async () => {
        const body = new FakeBody();
        const pending = readBoundedResponseBody(asBody(body), 16);
        expect(body.resumed).toBe(true);
        body.emit('data', Buffer.from('hello'));
        body.emit('end');
        const result = await pending;
        if (Result.isError(result)) {
            throw result.error;
        }
        expect(result.value.toString()).toBe('hello');
    });

    it('aborts and drains the socket once the body exceeds the byte limit', async () => {
        const body = new FakeBody();
        const pending = readBoundedResponseBody(asBody(body), 8);
        body.emit('data', Buffer.alloc(9, 1));
        const result = await pending;

        expect(Result.isError(result)).toBe(true);
        if (!Result.isError(result)) {
            throw new Error('expected too_large');
        }
        expect(result.error).toEqual({ kind: 'too_large' });
        // The over-limit path pauses the stream and drains the rest of the socket.
        expect(body.paused).toBe(true);
        expect(body.dumpCount).toBe(1);
    });

    it('settles with a stream_error carrying the cause when the body errors', async () => {
        const body = new FakeBody();
        const pending = readBoundedResponseBody(asBody(body), 16);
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
        const body = new FakeBody();
        const pending = readBoundedResponseBody(asBody(body), 16);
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

function responseWith(args: {
    readonly statusCode: number;
    readonly headers?: Record<string, string>;
    readonly body: FakeBody;
}): BoundedHttpResponse {
    return {
        statusCode: args.statusCode,
        headers: args.headers ?? {},
        body: asBody(args.body),
    };
}

describe('fetchBoundedBody', () => {
    it('buffers a within-bound 2xx body and returns it', async () => {
        const body = new FakeBody();
        const pending = fetchBoundedBody(responseWith({ statusCode: 200, body }), 16);
        body.emit('data', Buffer.from('hi'));
        body.emit('end');

        const result = await pending;
        expect(result).toEqual({ kind: 'ok', body: Buffer.from('hi') });
    });

    it('reports a non-2xx status and drains the body without reading it', async () => {
        const body = new FakeBody();
        const result = await fetchBoundedBody(responseWith({ statusCode: 503, body }), 16);

        expect(result).toEqual({ kind: 'http_error', statusCode: 503 });
        expect(body.dumpCount).toBe(1);
        // A non-2xx body is drained, never resumed for buffering.
        expect(body.resumed).toBe(false);
    });

    it('rejects an over-cap body announced by content-length before buffering it', async () => {
        const body = new FakeBody();
        const result = await fetchBoundedBody(
            responseWith({ statusCode: 200, headers: { 'content-length': '100' }, body }),
            16,
        );

        expect(result).toEqual({ kind: 'too_large' });
        expect(body.dumpCount).toBe(1);
        expect(body.resumed).toBe(false);
    });

    it('rejects a streamed body that exceeds the byte bound', async () => {
        const body = new FakeBody();
        const pending = fetchBoundedBody(responseWith({ statusCode: 200, body }), 8);
        body.emit('data', Buffer.alloc(9, 1));

        const result = await pending;
        expect(result).toEqual({ kind: 'too_large' });
        expect(body.dumpCount).toBe(1);
    });

    it('surfaces a stream error with its cause', async () => {
        const body = new FakeBody();
        const pending = fetchBoundedBody(responseWith({ statusCode: 200, body }), 16);
        const cause = new Error('socket hang up');
        body.emit('error', cause);

        const result = await pending;
        expect(result).toEqual({ kind: 'stream_error', cause });
    });
});
