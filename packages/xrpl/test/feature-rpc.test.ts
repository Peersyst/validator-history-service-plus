import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from '@jest/globals';
import { Result, amendmentIdToString } from '@vhs-plus/domain';
import { fetchFeatureRpc } from '../src/rpc/feature.ts';
import { jsonHttpResponse as responseFor, requesterRouting } from './support/http.ts';
import { asRecord } from '../src/value-parsers.ts';

// Fixture provenance: feature.json was captured 2026-07-07 with curl against
// https://s1.ripple.com:51234, method feature, params [{ ledger_index: 'current' }]. It contains 104 amendments, each with
// a name, enabled boolean, server-local supported boolean, plus a top-level warnings array from Clio.
// feature-majority.json is an identity- and endpoint-redacted Mainnet response captured 2026-07-22
// from rippled 3.2.0. Its non-null majority is a JSON integer in whole XRPL NetClock seconds; entries
// without majority omit the field, and the response contains no explicit null majority.
const here = dirname(fileURLToPath(import.meta.url));
const featureFixture = JSON.parse(readFileSync(join(here, 'fixtures/feature.json'), 'utf8')) as Record<string, unknown>;
const majorityFixture = JSON.parse(readFileSync(join(here, 'fixtures/feature-majority.json'), 'utf8')) as Record<
    string,
    unknown
>;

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
                majorityAt: null,
            });

            const missingNameKey = Object.keys(featuresRecord(body))[1];
            if (missingNameKey === undefined) {
                throw new Error('fixture needs at least two features');
            }
            const missingName = result.value.find((entry) => amendmentIdToString(entry.amendmentId) === missingNameKey);
            expect(missingName?.name).toBeNull();
        }
    });

    it('maps the fixture-proven Mainnet majority from XRPL epoch seconds to its exact UTC instant', async () => {
        const result = await fetchWithBody(cloneJson(majorityFixture));

        expect(Result.isError(result)).toBe(false);
        if (!Result.isError(result)) {
            const majority = result.value.find(
                (entry) =>
                    amendmentIdToString(entry.amendmentId) ===
                    '21B8D2F76F68E11E9C077A43BBBC394136E9987E99DDB73966DD68419467E431',
            );
            expect(majority).toMatchObject({
                name: 'fixCleanup3_2_0',
                enabled: false,
                majorityAt: new Date('2026-07-15T09:57:00.000Z'),
            });
            expect(result.value.filter((entry) => entry.majorityAt !== null)).toHaveLength(1);
        }
    });

    it.each([
        ['explicit null', null],
        ['numeric string', '837424620'],
        ['fractional seconds', 837424620.5],
        ['negative seconds', -1],
        ['out-of-range NetClock seconds', 0x1_0000_0000],
        ['millisecond units', 837424620000],
        ['ISO date string', '2026-07-15T09:57:00.000Z'],
    ])('rejects a present majority encoded as %s', async (_name, majority) => {
        const result = await fetchWithBody(
            featureBody((draft) => {
                featureEntry(draft, firstFeatureKey(draft)).majority = majority;
            }),
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('feature_rpc_invalid');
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
        expect(routed.calls[0]?.body).toEqual({ method: 'feature', params: [{ ledger_index: 'current' }] });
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
