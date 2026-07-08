import { Result, parseLedgerIndex, type LedgerIndex, type NegativeUnlEntryObservation } from '@vhs-plus/domain';
import { validatorMasterKeyFromHex } from '../keys.ts';
import { rippleTimeToDate } from '../time.ts';
import { asRecord, toNonEmptyStringOrNull, toUintOrNull } from '../value-parsers.ts';
import { postJsonRpcRoot, type HttpRequester, type JsonRpcRequestBody, type JsonRpcRootError } from './rpc.ts';

/** Fixed keylet of the on-ledger NegativeUNL singleton. */
export const NEGATIVE_UNL_KEYLET_INDEX = '2E8A59AA9D3B5B186B0B9E0F62E6C02587CA74A4D778938E957B6357D364B244';

export type NegativeUnlRpcReason = 'negative_unl_rpc_failed' | 'negative_unl_rpc_invalid';

export class NegativeUnlRpcError extends Error {
    readonly reason: NegativeUnlRpcReason;

    constructor(reason: NegativeUnlRpcReason, message: string) {
        super(message);
        this.name = 'NegativeUnlRpcError';
        this.reason = reason;
    }
}

/** Domain snapshot minus observedAt, the worker stamps the clock. */
export interface NegativeUnlRpcSnapshot {
    readonly ledgerIndex: LedgerIndex;
    readonly ledgerCloseTime: Date;
    readonly entries: readonly NegativeUnlEntryObservation[];
}

/** Fetch a validated ledger and the NegativeUNL singleton pinned to that same ledger index. */
export async function fetchNegativeUnlRpc(
    args: { readonly url: string; readonly timeoutMs: number; readonly signal?: AbortSignal },
    requester?: HttpRequester,
): Promise<Result<NegativeUnlRpcSnapshot, NegativeUnlRpcError>> {
    const ledgerResponse = await postNegativeUnlRpc(args, ledgerRequestBody(), requester);
    if (Result.isError(ledgerResponse)) {
        return Result.err(ledgerResponse.error);
    }

    const ledger = parseValidatedLedger(ledgerResponse.value);
    if (Result.isError(ledger)) {
        return Result.err(ledger.error);
    }

    const entryResponse = await postNegativeUnlRpc(
        args,
        ledgerEntryRequestBody(ledger.value.ledgerIndexNumber),
        requester,
    );
    if (Result.isError(entryResponse)) {
        return Result.err(entryResponse.error);
    }

    const entries = parseNegativeUnlEntries(entryResponse.value, ledger.value.ledgerIndexNumber);
    if (Result.isError(entries)) {
        return Result.err(entries.error);
    }

    return Result.ok({
        ledgerIndex: ledger.value.ledgerIndex,
        ledgerCloseTime: ledger.value.ledgerCloseTime,
        entries: entries.value,
    });
}

function ledgerRequestBody(): JsonRpcRequestBody {
    return {
        method: 'ledger',
        params: [{ ledger_index: 'validated', transactions: false, expand: false, accounts: false }],
    };
}

function ledgerEntryRequestBody(ledgerIndex: number): JsonRpcRequestBody {
    return {
        method: 'ledger_entry',
        params: [{ index: NEGATIVE_UNL_KEYLET_INDEX, ledger_index: ledgerIndex }],
    };
}

async function postNegativeUnlRpc(
    args: { readonly url: string; readonly timeoutMs: number; readonly signal?: AbortSignal },
    body: JsonRpcRequestBody,
    requester?: HttpRequester,
): Promise<Result<Record<string, unknown>, NegativeUnlRpcError>> {
    const response = await postJsonRpcRoot(args, body, requester);
    if (Result.isError(response)) {
        return Result.err(mapNegativeUnlTransportError(response.error));
    }
    return response;
}

function parseValidatedLedger(
    root: Record<string, unknown>,
): Result<
    { readonly ledgerIndex: LedgerIndex; readonly ledgerIndexNumber: number; readonly ledgerCloseTime: Date },
    NegativeUnlRpcError
> {
    const result = asRecord(root.result);
    if (result === null) {
        return invalid('ledger RPC result must be an object');
    }

    if (result.error !== undefined) {
        return Result.err(
            new NegativeUnlRpcError('negative_unl_rpc_failed', `ledger RPC returned ${String(result.error)}`),
        );
    }

    if (result.validated === false) {
        return invalid('ledger RPC answered with unvalidated data for the validated ledger request');
    }

    const ledgerIndexNumber = toUintOrNull(result.ledger_index);
    if (ledgerIndexNumber === null) {
        return invalid('ledger RPC result must include a valid ledger_index');
    }

    const ledgerIndex = parseLedgerIndex(ledgerIndexNumber);
    if (Result.isError(ledgerIndex)) {
        return invalid(ledgerIndex.error.message);
    }

    const ledger = asRecord(result.ledger);
    if (ledger === null) {
        return invalid('ledger RPC result must include a ledger object');
    }

    if (ledger.ledger_index !== undefined) {
        const nestedLedgerIndex = toUintOrNull(ledger.ledger_index);
        if (nestedLedgerIndex === null) {
            return invalid('ledger RPC ledger object must include a valid ledger_index when present');
        }
        if (nestedLedgerIndex !== ledgerIndexNumber) {
            return invalid('ledger RPC nested ledger_index differs from top-level ledger_index');
        }
    }

    const closeTime = toUintOrNull(ledger.close_time);
    if (closeTime === null) {
        return invalid('ledger RPC result must include a valid ledger close_time');
    }

    return Result.ok({
        ledgerIndex: ledgerIndex.value,
        ledgerIndexNumber,
        ledgerCloseTime: rippleTimeToDate(closeTime),
    });
}

function parseNegativeUnlEntries(
    root: Record<string, unknown>,
    pinnedLedgerIndex: number,
): Result<readonly NegativeUnlEntryObservation[], NegativeUnlRpcError> {
    const result = asRecord(root.result);
    if (result === null) {
        return invalid('ledger_entry RPC result must be an object');
    }

    if (result.error === 'entryNotFound') {
        const metadata = validatePinnedLedgerEntryMetadata(result, pinnedLedgerIndex);
        if (Result.isError(metadata)) {
            return Result.err(metadata.error);
        }
        return Result.ok([]);
    }
    if (result.error !== undefined) {
        return Result.err(
            new NegativeUnlRpcError('negative_unl_rpc_failed', `ledger_entry RPC returned ${String(result.error)}`),
        );
    }

    // The request pins the exact validated index from step 1 and the snapshot is stamped with that
    // index and close time. A successful reply that echoes a different ledger, or explicitly marks
    // itself unvalidated, would attach entries to a ledger they were not read from, so it rejects
    // the whole read rather than trusting that the pin was honored.
    const metadata = validatePinnedLedgerEntryMetadata(result, pinnedLedgerIndex);
    if (Result.isError(metadata)) {
        return Result.err(metadata.error);
    }

    const node = asRecord(result.node);
    if (node === null) {
        return invalid('ledger_entry RPC result must include a node object');
    }
    if (node.LedgerEntryType !== 'NegativeUNL') {
        return invalid('ledger_entry RPC node must be a NegativeUNL object');
    }

    const disabledValidators = node.DisabledValidators;
    if (disabledValidators === undefined) {
        return Result.ok([]);
    }
    if (!Array.isArray(disabledValidators)) {
        return invalid('NegativeUNL DisabledValidators must be an array');
    }

    const entries: NegativeUnlEntryObservation[] = [];
    const seen = new Set<string>();
    for (const entry of disabledValidators) {
        // Do not filter malformed entries: a silently dropped entry would read as absence downstream and
        // manufacture a false close.
        const parsed = parseDisabledValidator(entry, pinnedLedgerIndex);
        if (Result.isError(parsed)) {
            return Result.err(parsed.error);
        }
        if (seen.has(parsed.value.validatorMasterKey)) {
            return invalid('NegativeUNL DisabledValidators must not duplicate validator keys');
        }
        seen.add(parsed.value.validatorMasterKey);
        entries.push(parsed.value);
    }

    return Result.ok(entries);
}

function validatePinnedLedgerEntryMetadata(
    result: Record<string, unknown>,
    pinnedLedgerIndex: number,
): Result<void, NegativeUnlRpcError> {
    const echoedLedgerIndex = toUintOrNull(result.ledger_index);
    if (echoedLedgerIndex !== null && echoedLedgerIndex !== pinnedLedgerIndex) {
        return invalid('ledger_entry RPC answered for a different ledger than the pinned index');
    }
    if (result.validated === false) {
        return invalid('ledger_entry RPC answered with unvalidated data for a pinned validated index');
    }
    return Result.ok(undefined);
}

function parseDisabledValidator(
    entry: unknown,
    pinnedLedgerIndex: number,
): Result<NegativeUnlEntryObservation, NegativeUnlRpcError> {
    const wrapped = asRecord(entry);
    const disabledValidator = wrapped === null ? null : asRecord(wrapped.DisabledValidator);
    if (disabledValidator === null) {
        return invalid('DisabledValidators entry must include a DisabledValidator object');
    }

    const publicKey = toNonEmptyStringOrNull(disabledValidator.PublicKey);
    if (publicKey === null) {
        return invalid('DisabledValidator must include a PublicKey');
    }

    const validatorMasterKey = validatorMasterKeyFromHex(publicKey);
    if (Result.isError(validatorMasterKey)) {
        return invalid(validatorMasterKey.error.message);
    }

    const firstLedgerSequenceNumber = toUintOrNull(disabledValidator.FirstLedgerSequence);
    if (firstLedgerSequenceNumber === null) {
        return invalid('DisabledValidator must include a valid FirstLedgerSequence');
    }

    if (firstLedgerSequenceNumber > pinnedLedgerIndex) {
        return invalid('DisabledValidator FirstLedgerSequence must not exceed the pinned validated ledger index');
    }

    const firstLedgerSequence = parseLedgerIndex(firstLedgerSequenceNumber);
    if (Result.isError(firstLedgerSequence)) {
        return invalid(firstLedgerSequence.error.message);
    }

    return Result.ok({
        validatorMasterKey: validatorMasterKey.value,
        firstLedgerSequence: firstLedgerSequence.value,
    });
}

function mapNegativeUnlTransportError(error: JsonRpcRootError): NegativeUnlRpcError {
    switch (error.kind) {
        case 'http_error':
            return new NegativeUnlRpcError('negative_unl_rpc_failed', `HTTP ${error.statusCode}`);
        case 'too_large':
            return new NegativeUnlRpcError('negative_unl_rpc_failed', 'negative UNL RPC response is too large');
        case 'stream_error':
            return new NegativeUnlRpcError('negative_unl_rpc_failed', String(error.cause));
        case 'request_failed':
            return new NegativeUnlRpcError('negative_unl_rpc_failed', String(error.cause));
        case 'invalid_json':
            return new NegativeUnlRpcError('negative_unl_rpc_invalid', String(error.cause));
        case 'non_object':
            return new NegativeUnlRpcError('negative_unl_rpc_invalid', 'RPC response must be an object');
    }
}

function invalid<T>(message: string): Result<T, NegativeUnlRpcError> {
    return Result.err(new NegativeUnlRpcError('negative_unl_rpc_invalid', message));
}
