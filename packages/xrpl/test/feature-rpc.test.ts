import { EventEmitter } from 'node:events';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from '@jest/globals';
import { Result, amendmentIdToString } from '@vhs-plus/domain';
import { fetchFeatureRpc } from '../src/rpc/feature.ts';
import type { BoundedHttpResponse, HttpRequester, HttpResponseBody } from '../src/response-body.ts';
import { asRecord } from '../src/value-parsers.ts';

// Fixture provenance: feature.json was captured 2026-07-07 with curl against
// https://s1.ripple.com:51234, method feature, params [{}]. It contains 104 amendments, each with
// a name, enabled boolean, server-local supported boolean, plus a top-level warnings array from Clio.
const here = dirname(fileURLToPath(import.meta.url));
const featureFixture = JSON.parse(readFileSync(join(here, 'fixtures/feature.json'), 'utf8')) as Record<string, unknown>;

interface RecordedCall {
    readonly url: string;
    readonly body: Record<string, unknown>;
    readonly signal: AbortSignal;
}

type Route = BoundedHttpResponse | ((body: Record<string, unknown>) => BoundedHttpResponse);

// Minimal stand-in for an undici response body, matching the manifest RPC test style.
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

function responseFor(args: {
    readonly body: unknown;
    readonly statusCode?: number;
    readonly contentLength?: string;
}): BoundedHttpResponse {
    const chunk = Buffer.from(JSON.stringify(args.body), 'utf8');
    return {
        statusCode: args.statusCode ?? 200,
        headers: args.contentLength === undefined ? {} : { 'content-length': args.contentLength },
        body: new FakeBody(chunk) as unknown as HttpResponseBody,
    };
}

function requesterRouting(routes: Readonly<Record<string, Route>>): {
    readonly requester: HttpRequester;
    readonly calls: RecordedCall[];
} {
    const calls: RecordedCall[] = [];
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

function cloneJson<T>(value: T): T {
    return JSON.parse(JSON.stringify(value)) as T;
}

function featureBody(mutator?: (body: Record<string, unknown>) => void): Record<string, unknown> {
    const body = cloneJson(featureFixture);
    mutator?.(body);
    return body;
}

function resultRecord(body: Record<string, unknown>): Record<string, unknown> {
    const result = asRecord(body.result);
    if (result === null) {
        throw new Error('fixture result must be an object');
    }
    return result;
}

function featuresRecord(body: Record<string, unknown>): Record<string, unknown> {
    const features = asRecord(resultRecord(body).features);
    if (features === null) {
        throw new Error('fixture features must be an object');
    }
    return features;
}

function featureEntry(body: Record<string, unknown>, key: string): Record<string, unknown> {
    const entry = asRecord(featuresRecord(body)[key]);
    if (entry === null) {
        throw new Error('fixture feature entry must be an object');
    }
    return entry;
}

function firstFeatureKey(body: Record<string, unknown>): string {
    const key = Object.keys(featuresRecord(body))[0];
    if (key === undefined) {
        throw new Error('fixture needs at least one feature');
    }
    return key;
}

function fetchWithBody(body: unknown): ReturnType<typeof fetchFeatureRpc> {
    const { requester } = requesterRouting({ feature: responseFor({ body }) });
    return fetchFeatureRpc({ url: 'http://rpc.test', timeoutMs: 5000 }, requester);
}

describe('fetchFeatureRpc', () => {
    it('maps the feature fixture and treats a missing name as null', async () => {
        const body = featureBody((draft) => {
            const keys = Object.keys(featuresRecord(draft));
            const keyWithoutName = keys[1];
            if (keyWithoutName === undefined) {
                throw new Error('fixture needs at least two features');
            }
            delete featureEntry(draft, keyWithoutName).name;
        });

        const result = await fetchWithBody(body);

        expect(Result.isError(result)).toBe(false);
        if (!Result.isError(result)) {
            expect(result.value).toHaveLength(104);
            const first = result.value.find(
                (entry) =>
                    amendmentIdToString(entry.amendmentId) ===
                    '00C1FC4A53E60AB02C864641002B3172F38677E29C26C5406685179B37E1EDAC',
            );
            expect(first).toEqual({
                amendmentId: first?.amendmentId,
                name: 'RequireFullyCanonicalSig',
                enabled: true,
            });

            const missingNameKey = Object.keys(featuresRecord(body))[1];
            if (missingNameKey === undefined) {
                throw new Error('fixture needs at least two features');
            }
            const missingName = result.value.find((entry) => amendmentIdToString(entry.amendmentId) === missingNameKey);
            expect(missingName?.name).toBeNull();
        }
    });

    it('does not require validated ledger metadata for feature catalog refresh', async () => {
        const result = await fetchWithBody(
            featureBody((draft) => {
                delete resultRecord(draft).validated;
                delete resultRecord(draft).ledger_index;
            }),
        );

        expect(Result.isError(result)).toBe(false);
        if (!Result.isError(result)) {
            expect(result.value).toHaveLength(104);
        }
    });

    it('ignores missing or malformed server-local supported fields', async () => {
        const body = featureBody((draft) => {
            const firstKey = firstFeatureKey(draft);
            delete featureEntry(draft, firstKey).supported;
            const secondKey = Object.keys(featuresRecord(draft))[1];
            if (secondKey === undefined) {
                throw new Error('fixture needs at least two features');
            }
            featureEntry(draft, secondKey).supported = 'not-a-status-signal';
        });

        const result = await fetchWithBody(body);

        expect(Result.isError(result)).toBe(false);
        if (!Result.isError(result)) {
            expect(result.value).toHaveLength(104);
        }
    });

    it('posts the public feature request body to the configured URL', async () => {
        const routed = requesterRouting({ feature: responseFor({ body: featureBody() }) });

        await fetchFeatureRpc({ url: 'http://rpc.test', timeoutMs: 5000 }, routed.requester);

        expect(routed.calls).toHaveLength(1);
        expect(routed.calls[0]?.url).toBe('http://rpc.test');
        expect(routed.calls[0]?.body).toEqual({ method: 'feature', params: [{}] });
    });

    it('treats an RPC result.error object as failed', async () => {
        const result = await fetchWithBody({ result: { error: { error: 'noPermission' } } });

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('feature_rpc_failed');
        }
    });

    it.each([
        {
            name: 'non-record features',
            mutate: (body: Record<string, unknown>) => {
                resultRecord(body).features = [];
            },
        },
        {
            name: 'invalid amendment-id key',
            mutate: (body: Record<string, unknown>) => {
                resultRecord(body).features = { invalid: { enabled: true } };
            },
        },
        {
            name: 'non-boolean enabled',
            mutate: (body: Record<string, unknown>) => {
                featureEntry(body, firstFeatureKey(body)).enabled = 'true';
            },
        },
    ])('treats $name as invalid', async ({ mutate }) => {
        const result = await fetchWithBody(featureBody(mutate));

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('feature_rpc_invalid');
        }
    });

    it('accepts an empty features record', async () => {
        const result = await fetchWithBody(
            featureBody((draft) => {
                resultRecord(draft).features = {};
            }),
        );

        expect(Result.isError(result)).toBe(false);
        if (!Result.isError(result)) {
            expect(result.value).toEqual([]);
        }
    });

    it('maps an oversized body to failed', async () => {
        const { requester } = requesterRouting({
            feature: responseFor({ body: featureBody(), contentLength: '1000001' }),
        });

        const result = await fetchFeatureRpc({ url: 'http://rpc.test', timeoutMs: 5000 }, requester);

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('feature_rpc_failed');
        }
    });
});
