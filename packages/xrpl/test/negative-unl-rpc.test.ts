import { EventEmitter } from 'node:events';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from '@jest/globals';
import { Result, ledgerIndexToNumber, parseLedgerIndex, type LedgerIndex } from '@vhs-plus/domain';
import { validatorMasterKeyFromHex } from '../src/keys.ts';
import { fetchNegativeUnlRpc, NEGATIVE_UNL_KEYLET_INDEX } from '../src/rpc/negative-unl.ts';
import type { BoundedHttpResponse, HttpRequester, HttpResponseBody } from '../src/response-body.ts';
import { asRecord } from '../src/value-parsers.ts';

// Fixture provenance: ledger-validated.json was captured 2026-07-07 with curl against
// https://s1.ripple.com:51234, method ledger, ledger_index validated, transactions false,
// expand false, accounts false. The top-level result.ledger_index is 105433827 and
// result.ledger.close_time is Ripple epoch seconds 836737740.
// Fixture provenance: negative-unl-entry-not-found.json was captured 2026-07-07 from the same
// server with method ledger_entry, the NegativeUNL keylet, and ledger_index 105433827.
// Fixture provenance: negative-unl-entry.json was captured 2026-07-07 from
// https://s2.ripple.com:51234 with method ledger_entry, the NegativeUNL keylet, and ledger_index
// 105418751. It includes one DisabledValidators entry and a ValidatorToReEnable field.
const here = dirname(fileURLToPath(import.meta.url));
const ledgerValidated = JSON.parse(readFileSync(join(here, 'fixtures/ledger-validated.json'), 'utf8')) as Record<
    string,
    unknown
>;
const negativeUnlEntryNotFound = JSON.parse(
    readFileSync(join(here, 'fixtures/negative-unl-entry-not-found.json'), 'utf8'),
) as Record<string, unknown>;
const negativeUnlEntry = JSON.parse(readFileSync(join(here, 'fixtures/negative-unl-entry.json'), 'utf8')) as Record<
    string,
    unknown
>;

interface RecordedCall {
    readonly url: string;
    readonly body: Record<string, unknown>;
    readonly signal: AbortSignal;
}

type Route = BoundedHttpResponse | ((body: Record<string, unknown>) => BoundedHttpResponse);

interface FailureCase {
    readonly name: string;
    readonly ledgerResponse?: () => BoundedHttpResponse;
    readonly ledgerEntryResponse?: () => BoundedHttpResponse;
}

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
    return rawResponse(Buffer.from(JSON.stringify(args.body), 'utf8'), args.statusCode, args.contentLength);
}

function rawResponse(body: string | Buffer, statusCode = 200, contentLength?: string): BoundedHttpResponse {
    const chunk = typeof body === 'string' ? Buffer.from(body, 'utf8') : body;
    return {
        statusCode,
        headers: contentLength === undefined ? {} : { 'content-length': contentLength },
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

function okLedgerResponse(mutator?: (body: Record<string, unknown>) => void): BoundedHttpResponse {
    const body = cloneJson(ledgerValidated);
    mutator?.(body);
    return responseFor({ body });
}

function okNegativeUnlResponse(mutator?: (body: Record<string, unknown>) => void): BoundedHttpResponse {
    const body = cloneJson(negativeUnlEntry);
    // A compliant server echoes the pinned index. The two fixtures were captured at different
    // ledgers (the populated NegativeUNL episode predates the validated-ledger capture), so align
    // the echo with the step 1 pin here; the mismatch rejection has its own case below.
    ledgerResult(body).ledger_index = ledgerResult(cloneJson(ledgerValidated)).ledger_index;
    mutator?.(body);
    return responseFor({ body });
}

function fetchWithRoutes(routes: Readonly<Record<string, Route>>) {
    const routed = requesterRouting(routes);
    const result = fetchNegativeUnlRpc(
        { url: 'http://rpc.test', timeoutMs: 5000, ledgerIndex: fixtureLedgerIndex() },
        routed.requester,
    );
    return { ...routed, result };
}

function fixtureLedgerIndex(): LedgerIndex {
    return ledgerIndex(105433827);
}

function indexBeforeFixture(): LedgerIndex {
    return ledgerIndex(105433826);
}

function ledgerIndex(value: number): LedgerIndex {
    const parsed = parseLedgerIndex(value);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function ledgerResult(body: Record<string, unknown>): Record<string, unknown> {
    const result = asRecord(body.result);
    if (result === null) {
        throw new Error('fixture result must be an object');
    }
    return result;
}

function ledgerObject(body: Record<string, unknown>): Record<string, unknown> {
    const ledger = asRecord(ledgerResult(body).ledger);
    if (ledger === null) {
        throw new Error('fixture ledger must be an object');
    }
    return ledger;
}

function negativeUnlNode(body: Record<string, unknown>): Record<string, unknown> {
    const node = asRecord(ledgerResult(body).node);
    if (node === null) {
        throw new Error('fixture node must be an object');
    }
    return node;
}

function firstDisabledValidator(body: Record<string, unknown>): Record<string, unknown> {
    const disabledValidators = negativeUnlNode(body).DisabledValidators;
    if (!Array.isArray(disabledValidators)) {
        throw new Error('fixture DisabledValidators must be an array');
    }
    const wrapped = asRecord(disabledValidators[0]);
    const disabledValidator = wrapped === null ? null : asRecord(wrapped.DisabledValidator);
    if (disabledValidator === null) {
        throw new Error('fixture DisabledValidator must be an object');
    }
    return disabledValidator;
}

async function expectNegativeUnlFailed(args: {
    readonly ledgerResponse?: BoundedHttpResponse;
    readonly ledgerEntryResponse?: BoundedHttpResponse;
}): Promise<void> {
    const { result } = fetchWithRoutes({
        ledger: args.ledgerResponse ?? okLedgerResponse(),
        ledger_entry: args.ledgerEntryResponse ?? okNegativeUnlResponse(),
    });
    const resolved = await result;
    expect(Result.isError(resolved)).toBe(true);
    if (Result.isError(resolved)) {
        expect(resolved.error.reason).toBe('negative_unl_rpc_failed');
    }
}

describe('fetchNegativeUnlRpc', () => {
    it('maps the populated fixture to a pinned snapshot and ignores ValidatorToReEnable', async () => {
        const { result } = fetchWithRoutes({
            ledger: okLedgerResponse(),
            ledger_entry: okNegativeUnlResponse((body) => {
                negativeUnlNode(body).ValidatorToReEnable = 'not-a-disabled-validator-entry';
            }),
        });

        const resolved = await result;

        expect(Result.isError(resolved)).toBe(false);
        if (!Result.isError(resolved)) {
            const expectedKey = validatorMasterKeyFromHex(
                'ED8252C2F91523126EEF9A21964C7E487A10D6D63D459139700DBC70D9F7BAD542',
            );
            if (Result.isError(expectedKey)) {
                throw expectedKey.error;
            }

            expect(ledgerIndexToNumber(resolved.value.ledgerIndex)).toBe(105433827);
            expect(resolved.value.ledgerCloseTime.toISOString()).toBe('2026-07-07T11:09:00.000Z');
            expect(resolved.value.entries).toHaveLength(1);
            const entry = resolved.value.entries[0];
            if (entry === undefined) {
                throw new Error('expected one NegativeUNL entry');
            }
            expect(entry.validatorMasterKey).toBe(expectedKey.value);
            expect(ledgerIndexToNumber(entry.firstLedgerSequence)).toBe(105411840);
        }
    });

    it('pins step 2 to the exact step 1 ledger index and the fixed keylet on the same URL', async () => {
        const { calls, result } = fetchWithRoutes({
            ledger: okLedgerResponse(),
            ledger_entry: okNegativeUnlResponse(),
        });

        await result;

        expect(calls).toHaveLength(2);
        expect(calls.map((call) => call.url)).toEqual(['http://rpc.test', 'http://rpc.test']);
        expect(calls[0]?.body).toEqual({
            method: 'ledger',
            params: [{ ledger_index: 105433827, transactions: false, expand: false, accounts: false }],
        });
        expect(calls[1]?.body).toEqual({
            method: 'ledger_entry',
            params: [{ index: NEGATIVE_UNL_KEYLET_INDEX, ledger_index: 105433827 }],
        });
    });

    it('rejects a ledger response that does not match the requested exact index before reading the entry', async () => {
        const routed = requesterRouting({
            ledger: okLedgerResponse(),
            ledger_entry: okNegativeUnlResponse(),
        });

        const result = await fetchNegativeUnlRpc(
            { url: 'http://rpc.test', timeoutMs: 5_000, ledgerIndex: indexBeforeFixture() },
            routed.requester,
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('negative_unl_rpc_invalid');
        }
        expect(routed.calls).toHaveLength(1);
        expect(routed.calls[0]?.body).toEqual({
            method: 'ledger',
            params: [{ ledger_index: 105433826, transactions: false, expand: false, accounts: false }],
        });
    });

    it('returns an empty successful snapshot for entryNotFound', async () => {
        const { result } = fetchWithRoutes({
            ledger: okLedgerResponse(),
            ledger_entry: responseFor({ body: cloneJson(negativeUnlEntryNotFound) }),
        });

        const resolved = await result;

        expect(Result.isError(resolved)).toBe(false);
        if (!Result.isError(resolved)) {
            expect(resolved.value.entries).toEqual([]);
        }
    });

    it('accepts entryNotFound with validated=true', async () => {
        const body = cloneJson(negativeUnlEntryNotFound);
        ledgerResult(body).validated = true;
        const { result } = fetchWithRoutes({
            ledger: okLedgerResponse(),
            ledger_entry: responseFor({ body }),
        });

        const resolved = await result;
        expect(Result.isError(resolved)).toBe(false);
    });

    it('accepts entryNotFound with a matching ledger_index echo', async () => {
        const body = cloneJson(negativeUnlEntryNotFound);
        ledgerResult(body).ledger_index = 105433827;
        const { result } = fetchWithRoutes({
            ledger: okLedgerResponse(),
            ledger_entry: responseFor({ body }),
        });

        const resolved = await result;
        expect(Result.isError(resolved)).toBe(false);
    });

    it.each([
        {
            name: 'an explicitly unvalidated reply',
            mutate: (body: Record<string, unknown>) => {
                ledgerResult(body).validated = false;
            },
        },
        {
            name: 'a ledger echo differing from the pinned index',
            mutate: (body: Record<string, unknown>) => {
                ledgerResult(body).ledger_index = 1;
            },
        },
    ])('rejects entryNotFound with $name', async ({ mutate }) => {
        const body = cloneJson(negativeUnlEntryNotFound);
        mutate(body);
        const { result } = fetchWithRoutes({
            ledger: okLedgerResponse(),
            ledger_entry: responseFor({ body }),
        });

        const resolved = await result;

        expect(Result.isError(resolved)).toBe(true);
        if (Result.isError(resolved)) {
            expect(resolved.error.reason).toBe('negative_unl_rpc_invalid');
        }
    });

    it('accepts a validated ledger reply with omitted optional validation metadata', async () => {
        const { result } = fetchWithRoutes({
            ledger: okLedgerResponse((body) => {
                delete ledgerResult(body).validated;
                delete ledgerObject(body).ledger_index;
            }),
            ledger_entry: okNegativeUnlResponse(),
        });

        const resolved = await result;

        expect(Result.isError(resolved)).toBe(false);
        if (!Result.isError(resolved)) {
            expect(ledgerIndexToNumber(resolved.value.ledgerIndex)).toBe(105433827);
        }
    });

    it('rejects a malformed present ledger.ledger_index on the validated ledger response', async () => {
        const { result } = fetchWithRoutes({
            ledger: okLedgerResponse((body) => {
                ledgerObject(body).ledger_index = '1e8';
            }),
            ledger_entry: okNegativeUnlResponse(),
        });

        const resolved = await result;
        expect(Result.isError(resolved)).toBe(true);
        if (Result.isError(resolved)) {
            expect(resolved.error.reason).toBe('negative_unl_rpc_invalid');
        }
    });

    it.each(['true', 1, null, [], {}])('rejects validated ledger metadata validated=%p', async (validated) => {
        const { result } = fetchWithRoutes({
            ledger: okLedgerResponse((body) => {
                ledgerResult(body).validated = validated;
            }),
            ledger_entry: okNegativeUnlResponse(),
        });

        const resolved = await result;
        expect(Result.isError(resolved)).toBe(true);
        if (Result.isError(resolved)) {
            expect(resolved.error.reason).toBe('negative_unl_rpc_invalid');
        }
    });

    it('treats result errors on the validated ledger read as a failure', async () => {
        await expectNegativeUnlFailed({
            ledgerResponse: responseFor({ body: { result: { error: 'noNetwork', status: 'error' } } }),
        });
    });

    it('treats lgrNotFound on the pinned ledger read as a failure', async () => {
        await expectNegativeUnlFailed({
            ledgerEntryResponse: responseFor({ body: { result: { error: 'lgrNotFound', status: 'error' } } }),
        });
    });

    it.each([
        {
            name: 'non-2xx on step 1',
            ledgerResponse: () => responseFor({ body: { error: 'boom' }, statusCode: 500 }),
        },
        {
            name: 'oversized body on step 1',
            ledgerResponse: () => responseFor({ body: { result: {} }, contentLength: '1000001' }),
        },
        {
            name: 'non-2xx on step 2',
            ledgerEntryResponse: () => responseFor({ body: { error: 'boom' }, statusCode: 500 }),
        },
        {
            name: 'oversized body on step 2',
            ledgerEntryResponse: () => responseFor({ body: { result: {} }, contentLength: '1000001' }),
        },
    ] satisfies readonly FailureCase[])('maps $name to failed', async ({ ledgerResponse, ledgerEntryResponse }) => {
        const args: {
            ledgerResponse?: BoundedHttpResponse;
            ledgerEntryResponse?: BoundedHttpResponse;
        } = {};
        if (ledgerResponse !== undefined) {
            args.ledgerResponse = ledgerResponse();
        }
        if (ledgerEntryResponse !== undefined) {
            args.ledgerEntryResponse = ledgerEntryResponse();
        }

        await expectNegativeUnlFailed(args);
    });

    it.each([
        { name: 'malformed JSON on step 1', ledgerResponse: () => rawResponse('{') },
        { name: 'non-object root on step 1', ledgerResponse: () => rawResponse('[]') },
        { name: 'malformed JSON on step 2', ledgerEntryResponse: () => rawResponse('{') },
        { name: 'non-object root on step 2', ledgerEntryResponse: () => rawResponse('[]') },
    ] satisfies readonly FailureCase[])('maps $name to invalid', async ({ ledgerResponse, ledgerEntryResponse }) => {
        const { result } = fetchWithRoutes({
            ledger: ledgerResponse?.() ?? okLedgerResponse(),
            ledger_entry: ledgerEntryResponse?.() ?? okNegativeUnlResponse(),
        });

        const resolved = await result;

        expect(Result.isError(resolved)).toBe(true);
        if (Result.isError(resolved)) {
            expect(resolved.error.reason).toBe('negative_unl_rpc_invalid');
        }
    });

    it.each([
        {
            name: 'missing ledger_index',
            mutate: (body: Record<string, unknown>) => {
                delete ledgerResult(body).ledger_index;
            },
        },
        {
            name: 'explicitly unvalidated reply',
            mutate: (body: Record<string, unknown>) => {
                ledgerResult(body).validated = false;
            },
        },
        {
            name: 'nested ledger_index differing from top-level ledger_index',
            mutate: (body: Record<string, unknown>) => {
                ledgerObject(body).ledger_index = 1;
            },
        },
        {
            name: 'missing close_time',
            mutate: (body: Record<string, unknown>) => {
                delete ledgerObject(body).close_time;
            },
        },
    ])('treats $name on step 1 as invalid', async ({ mutate }) => {
        const body = cloneJson(ledgerValidated);
        mutate(body);
        const { result } = fetchWithRoutes({
            ledger: responseFor({ body }),
            ledger_entry: okNegativeUnlResponse(),
        });

        const resolved = await result;

        expect(Result.isError(resolved)).toBe(true);
        if (Result.isError(resolved)) {
            expect(resolved.error.reason).toBe('negative_unl_rpc_invalid');
        }
    });

    it.each([
        { name: 'populated response', body: () => cloneJson(negativeUnlEntry) },
        { name: 'entryNotFound response', body: () => cloneJson(negativeUnlEntryNotFound) },
    ])('accepts omitted optional pinned metadata on the $name', async ({ body: makeBody }) => {
        const body = makeBody();
        delete ledgerResult(body).validated;
        delete ledgerResult(body).ledger_index;
        const { result } = fetchWithRoutes({
            ledger: okLedgerResponse(),
            ledger_entry: responseFor({ body }),
        });

        const resolved = await result;
        expect(Result.isError(resolved)).toBe(false);
    });

    it.each([
        { name: 'populated response', body: () => cloneJson(negativeUnlEntry) },
        { name: 'entryNotFound response', body: () => cloneJson(negativeUnlEntryNotFound) },
    ])('rejects malformed present pinned metadata on the $name', async ({ body: makeBody }) => {
        for (const validated of ['true', 1, null, [], {}]) {
            const body = makeBody();
            ledgerResult(body).validated = validated;
            const { result } = fetchWithRoutes({
                ledger: okLedgerResponse(),
                ledger_entry: responseFor({ body }),
            });
            const resolved = await result;
            expect(Result.isError(resolved)).toBe(true);
            if (Result.isError(resolved)) {
                expect(resolved.error.reason).toBe('negative_unl_rpc_invalid');
            }
        }

        for (const ledgerIndex of ['1e8', ' 105433827', 1.5, -1, Number.MAX_SAFE_INTEGER + 1, null, [], {}]) {
            const body = makeBody();
            ledgerResult(body).ledger_index = ledgerIndex;
            const { result } = fetchWithRoutes({
                ledger: okLedgerResponse(),
                ledger_entry: responseFor({ body }),
            });
            const resolved = await result;
            expect(Result.isError(resolved)).toBe(true);
            if (Result.isError(resolved)) {
                expect(resolved.error.reason).toBe('negative_unl_rpc_invalid');
            }
        }
    });

    it.each([
        {
            name: 'bad hex key',
            mutate: (body: Record<string, unknown>) => {
                firstDisabledValidator(body).PublicKey = 'not-hex';
            },
        },
        {
            name: 'fractional FirstLedgerSequence',
            mutate: (body: Record<string, unknown>) => {
                firstDisabledValidator(body).FirstLedgerSequence = 105411840.5;
            },
        },
        {
            name: 'future FirstLedgerSequence',
            mutate: (body: Record<string, unknown>) => {
                firstDisabledValidator(body).FirstLedgerSequence = 105433828;
            },
        },
        {
            name: 'duplicate validator key',
            mutate: (body: Record<string, unknown>) => {
                const disabledValidators = negativeUnlNode(body).DisabledValidators;
                if (!Array.isArray(disabledValidators)) {
                    throw new Error('fixture DisabledValidators must be an array');
                }
                disabledValidators.push(cloneJson(disabledValidators[0]));
            },
        },
        {
            name: 'wrong LedgerEntryType',
            mutate: (body: Record<string, unknown>) => {
                negativeUnlNode(body).LedgerEntryType = 'AccountRoot';
            },
        },
        {
            name: 'echoed ledger index differing from the pinned index',
            mutate: (body: Record<string, unknown>) => {
                ledgerResult(body).ledger_index = 1;
            },
        },
        {
            name: 'explicitly unvalidated reply',
            mutate: (body: Record<string, unknown>) => {
                ledgerResult(body).validated = false;
            },
        },
    ])('rejects the whole NegativeUNL read for $name', async ({ mutate }) => {
        const { result } = fetchWithRoutes({
            ledger: okLedgerResponse(),
            ledger_entry: okNegativeUnlResponse(mutate),
        });

        const resolved = await result;

        expect(Result.isError(resolved)).toBe(true);
        if (Result.isError(resolved)) {
            expect(resolved.error.reason).toBe('negative_unl_rpc_invalid');
        }
    });

    it('maps a pre-aborted caller signal to failed without hanging', async () => {
        const controller = new AbortController();
        controller.abort();
        const routed = requesterRouting({
            ledger: okLedgerResponse(),
            ledger_entry: okNegativeUnlResponse(),
        });

        const result = await fetchNegativeUnlRpc(
            {
                url: 'http://rpc.test',
                timeoutMs: 5000,
                ledgerIndex: fixtureLedgerIndex(),
                signal: controller.signal,
            },
            routed.requester,
        );

        expect(Result.isError(result)).toBe(true);
        if (Result.isError(result)) {
            expect(result.error.reason).toBe('negative_unl_rpc_failed');
        }
    });
});
