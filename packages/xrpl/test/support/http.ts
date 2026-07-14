import { EventEmitter } from 'node:events';
import type { BoundedHttpResponse, HttpRequester, HttpResponseBody } from '../../src/response-body.ts';
import { asRecord } from '../../src/value-parsers.ts';

/** A recorded JSON-RPC HTTP request made through requesterRouting. */
export interface RecordedHttpCall {
    readonly url: string;
    readonly body: Record<string, unknown>;
    readonly signal: AbortSignal;
}

/** A fixed or request-dependent response selected by JSON-RPC method. */
export type HttpRoute = BoundedHttpResponse | ((body: Record<string, unknown>) => BoundedHttpResponse);

/** Configuration for an inspectable fake HTTP response body. */
export interface FakeHttpResponseBodyOptions {
    readonly autoPump?: boolean;
    readonly dumpError?: Error;
}

/**
 * Inspectable response body that can either emit configured chunks on resume or be driven manually by a test.
 */
export class FakeHttpResponseBody extends EventEmitter {
    dumpCalls = 0;
    dumpStartedAfterChunks: number | null = null;
    pauseCalls = 0;
    resumeCalls = 0;

    private cursor = 0;
    private paused = true;
    private pumping = false;
    private ended = false;

    constructor(
        private readonly chunks: readonly Buffer[] = [],
        private readonly opts: FakeHttpResponseBodyOptions = {},
    ) {
        super();
    }

    resume(): this {
        this.resumeCalls += 1;
        this.paused = false;
        if (this.opts.autoPump !== false) {
            void this.pump();
        }
        return this;
    }

    pause(): this {
        this.pauseCalls += 1;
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
        if (this.pumping || this.ended) {
            return;
        }
        this.pumping = true;
        while (!this.paused && this.cursor < this.chunks.length) {
            const chunk = this.chunks[this.cursor];
            if (chunk === undefined) {
                break;
            }
            this.cursor += 1;
            this.emit('data', chunk);
            await Promise.resolve();
        }
        if (!this.paused && this.cursor >= this.chunks.length) {
            this.ended = true;
            this.emit('end');
        }
        this.pumping = false;
    }
}

/** Adapt the fake body to the undici response-body contract used by production code. */
export function asHttpResponseBody(body: FakeHttpResponseBody): HttpResponseBody {
    // SAFETY: FakeHttpResponseBody implements the response-body methods and EventEmitter contract used by the adapter.
    return body as unknown as HttpResponseBody;
}

/** Creates a bounded HTTP response around an inspectable fake response body. */
export function httpResponse(args: {
    readonly body: FakeHttpResponseBody;
    readonly statusCode?: number | undefined;
    readonly contentLength?: string | undefined;
}): BoundedHttpResponse {
    return {
        statusCode: args.statusCode ?? 200,
        headers: args.contentLength === undefined ? {} : { 'content-length': args.contentLength },
        body: asHttpResponseBody(args.body),
    };
}

/** Creates a bounded HTTP response whose body is JSON encoded into one chunk. */
export function jsonHttpResponse(args: {
    readonly body: unknown;
    readonly statusCode?: number | undefined;
    readonly contentLength?: string | undefined;
}): BoundedHttpResponse {
    const encoded = JSON.stringify(args.body);
    const chunks = encoded === undefined ? [] : [Buffer.from(encoded, 'utf8')];
    return httpResponse({
        body: new FakeHttpResponseBody(chunks),
        statusCode: args.statusCode,
        contentLength: args.contentLength,
    });
}

/** Creates a bounded HTTP response whose raw body is emitted as one chunk. */
export function rawHttpResponse(args: {
    readonly body: string | Buffer;
    readonly statusCode?: number | undefined;
    readonly contentLength?: string | undefined;
}): BoundedHttpResponse {
    const chunk = typeof args.body === 'string' ? Buffer.from(args.body, 'utf8') : args.body;
    return httpResponse({
        body: new FakeHttpResponseBody([chunk]),
        statusCode: args.statusCode,
        contentLength: args.contentLength,
    });
}

/** Returns a requester that always resolves to the supplied response. */
export function requesterReturning(response: BoundedHttpResponse): HttpRequester {
    return async () => response;
}

/** Routes JSON-RPC requests by method and records parsed request data. */
export function requesterRouting(routes: Readonly<Record<string, HttpRoute>>): {
    readonly requester: HttpRequester;
    readonly calls: RecordedHttpCall[];
} {
    const calls: RecordedHttpCall[] = [];
    const requester: HttpRequester = async (url, options) => {
        const parsed = asRecord(JSON.parse(options.body ?? '{}'));
        if (parsed === null || typeof parsed.method !== 'string') {
            throw new Error('request body must carry a method');
        }
        calls.push({ url, body: parsed, signal: options.signal });
        const route = routes[parsed.method];
        if (route === undefined) {
            throw new Error(`unexpected method ${parsed.method}`);
        }
        return typeof route === 'function' ? route(parsed) : route;
    };
    return { requester, calls };
}
