import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from '@jest/globals';
import { Result, amendmentIdToString } from '@vhs-plus/domain';
import { AMENDMENTS_KEYLET_INDEX, fetchAmendmentRpc, type AmendmentRpcReason } from '../src/rpc/amendment.ts';
import { asRecord } from '../src/value-parsers.ts';
import { jsonHttpResponse as responseFor, requesterRouting } from './support/http.ts';

// feature-majority.json is an endpoint-redacted Mainnet response captured 2026-07-22. The
// ledger_entry bodies below preserve the relevant shape and values from the validated Amendments
// object on s1.ripple.com:51234: fixCleanup3_2_0 gained majority at XRPL time 837424620.
const here = dirname(fileURLToPath(import.meta.url));
const featureFixture = JSON.parse(readFileSync(join(here, 'fixtures/feature-majority.json'), 'utf8')) as Record<
    string,
    unknown
>;
const fixCleanupId = '21B8D2F76F68E11E9C077A43BBBC394136E9987E99DDB73966DD68419467E431';

function cloneJson<T>(value: T): T {
    return JSON.parse(JSON.stringify(value)) as T;
}

function featureBody(mutator?: (body: Record<string, unknown>) => void): Record<string, unknown> {
    const body = cloneJson(featureFixture);
    mutator?.(body);
    return body;
}

function featureEntry(body: Record<string, unknown>, amendmentId: string): Record<string, unknown> {
    const result = asRecord(body.result);
    const features = result === null ? null : asRecord(result.features);
    const entry = features === null ? null : asRecord(features[amendmentId]);
    if (entry === null) {
        throw new Error('fixture feature entry must be an object');
    }
    return entry;
}

function ledgerEntryBody(
    args: {
        readonly enabled?: readonly string[];
        readonly majorities?: readonly { readonly amendmentId: string; readonly closeTime: unknown }[];
        readonly mutate?: (body: Record<string, unknown>) => void;
    } = {},
): Record<string, unknown> {
    const body: Record<string, unknown> = {
        result: {
            index: AMENDMENTS_KEYLET_INDEX,
            ledger_hash: 'A'.repeat(64),
            ledger_index: 105796312,
            validated: true,
            status: 'success',
            node: {
                Amendments: [...(args.enabled ?? [])],
                Flags: 0,
                LedgerEntryType: 'Amendments',
                Majorities: (args.majorities ?? []).map((majority) => ({
                    Majority: {
                        Amendment: majority.amendmentId,
                        CloseTime: majority.closeTime,
                    },
                })),
                index: AMENDMENTS_KEYLET_INDEX,
            },
        },
    };
    args.mutate?.(body);
    return body;
}

function entryNotFoundBody(mutate?: (body: Record<string, unknown>) => void): Record<string, unknown> {
    const body: Record<string, unknown> = {
        result: {
            error: 'entryNotFound',
            error_code: 98,
            error_message: 'Entry not found.',
            status: 'error',
            request: {
                method: 'ledger_entry',
                params: [{ index: AMENDMENTS_KEYLET_INDEX, ledger_index: 'validated' }],
            },
        },
    };
    mutate?.(body);
    return body;
}

function fetchWithBodies(feature: unknown, ledgerEntry: unknown) {
    const routed = requesterRouting({
        feature: responseFor({ body: feature }),
        ledger_entry: responseFor({ body: ledgerEntry }),
    });
    const result = fetchAmendmentRpc({ url: 'http://rpc.test', timeoutMs: 5000 }, routed.requester);
    return { ...routed, result };
}

function resultRecord(body: Record<string, unknown>): Record<string, unknown> {
    const result = asRecord(body.result);
    if (result === null) {
        throw new Error('body result must be an object');
    }
    return result;
}

async function expectInvalid(feature: unknown, ledgerEntry: unknown): Promise<void> {
    const { result } = fetchWithBodies(feature, ledgerEntry);
    const resolved = await result;
    expect(Result.isError(resolved)).toBe(true);
    if (Result.isError(resolved)) {
        const reason: AmendmentRpcReason = resolved.error.reason;
        expect(reason).toBe('amendment_rpc_invalid');
    }
}

describe('fetchAmendmentRpc', () => {
    it('uses the validated Amendments object when feature omits the active majority', async () => {
        const feature = featureBody((body) => {
            delete featureEntry(body, fixCleanupId).majority;
        });
        const { calls, result } = fetchWithBodies(
            feature,
            ledgerEntryBody({
                majorities: [{ amendmentId: fixCleanupId, closeTime: 837424620 }],
            }),
        );

        const resolved = await result;

        expect(Result.isError(resolved)).toBe(false);
        if (!Result.isError(resolved)) {
            const amendment = resolved.value.find((entry) => amendmentIdToString(entry.amendmentId) === fixCleanupId);
            expect(amendment).toMatchObject({
                name: 'fixCleanup3_2_0',
                enabled: false,
                majorityAt: new Date('2026-07-15T09:57:00.000Z'),
            });
        }
        expect(calls.map((call) => call.body)).toEqual([
            { method: 'feature', params: [{ ledger_index: 'current' }] },
            {
                method: 'ledger_entry',
                params: [{ index: AMENDMENTS_KEYLET_INDEX, ledger_index: 'validated' }],
            },
        ]);
    });

    it('overrides server-local feature status with ledger enabled and majority absence', async () => {
        const { result } = fetchWithBodies(featureBody(), ledgerEntryBody({ enabled: [fixCleanupId] }));

        const resolved = await result;

        expect(Result.isError(resolved)).toBe(false);
        if (!Result.isError(resolved)) {
            const amendment = resolved.value.find((entry) => amendmentIdToString(entry.amendmentId) === fixCleanupId);
            expect(amendment).toMatchObject({
                name: 'fixCleanup3_2_0',
                enabled: true,
                majorityAt: null,
            });
        }
    });

    it('retains an on-ledger amendment that is unknown to the answering server catalog', async () => {
        const ledgerOnlyId = 'B'.repeat(64);
        const { result } = fetchWithBodies(featureBody(), ledgerEntryBody({ enabled: [ledgerOnlyId] }));

        const resolved = await result;

        expect(Result.isError(resolved)).toBe(false);
        if (!Result.isError(resolved)) {
            const amendment = resolved.value.find((entry) => amendmentIdToString(entry.amendmentId) === ledgerOnlyId);
            expect(amendment).toMatchObject({ name: null, enabled: true, majorityAt: null });
        }
    });

    it('keeps a majorities-only amendment on the amendment list', async () => {
        const majorityOnlyId = 'C'.repeat(64);
        const { result } = fetchWithBodies(
            featureBody(),
            ledgerEntryBody({ majorities: [{ amendmentId: majorityOnlyId, closeTime: 837424620 }] }),
        );

        const resolved = await result;

        expect(Result.isError(resolved)).toBe(false);
        if (!Result.isError(resolved)) {
            const amendment = resolved.value.find((entry) => amendmentIdToString(entry.amendmentId) === majorityOnlyId);
            expect(amendment).toMatchObject({
                name: null,
                enabled: false,
                majorityAt: new Date('2026-07-15T09:57:00.000Z'),
            });
        }
    });

    it('treats an absent Amendments singleton as nothing enabled and nothing holding majority', async () => {
        const { result } = fetchWithBodies(featureBody(), entryNotFoundBody());

        const resolved = await result;

        expect(Result.isError(resolved)).toBe(false);
        if (!Result.isError(resolved)) {
            expect(resolved.value.length).toBeGreaterThan(0);
            expect(resolved.value.every((entry) => !entry.enabled && entry.majorityAt === null)).toBe(true);
        }
    });

    it.each([
        ['non-numeric CloseTime', '837424620'],
        ['fractional CloseTime', 837424620.5],
        ['out-of-range CloseTime', 0x1_0000_0000],
    ])('rejects %s', async (_name, closeTime) => {
        await expectInvalid(featureBody(), ledgerEntryBody({ majorities: [{ amendmentId: fixCleanupId, closeTime }] }));
    });

    it('rejects an unvalidated Amendments object', async () => {
        await expectInvalid(
            featureBody(),
            ledgerEntryBody({
                mutate: (body) => {
                    resultRecord(body).validated = false;
                },
            }),
        );
    });

    it('rejects an unvalidated entryNotFound answer', async () => {
        await expectInvalid(
            featureBody(),
            entryNotFoundBody((body) => {
                resultRecord(body).validated = false;
            }),
        );
    });

    it('maps an invalid feature catalog into the combined amendment error family without reading ledger_entry', async () => {
        const routed = requesterRouting({
            feature: responseFor({ body: { result: { features: [] } } }),
            ledger_entry: responseFor({ body: ledgerEntryBody() }),
        });

        const result = await fetchAmendmentRpc({ url: 'http://rpc.test', timeoutMs: 5000 }, routed.requester);

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('amendment_rpc_invalid');
        }
        expect(routed.calls.map((call) => call.body.method)).toEqual(['feature']);
    });
});
