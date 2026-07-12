import {
    Result,
    ledgerIndexToNumber,
    parseLedgerHash,
    parseLedgerIndex,
    type LedgerClose,
    type LedgerIndex,
} from '@vhs-plus/domain';
import { rippleTimeToDate } from '../time.ts';
import { asRecord, toUintOrNull } from '../value-parsers.ts';
import {
    postJsonRpcRoot,
    type HttpRequester,
    type JsonRpcPostArgs,
    type JsonRpcRequestBody,
    type JsonRpcRootError,
} from './rpc.ts';

export type ValidatedLedgerCloseRpcReason =
    | 'aborted'
    | 'request_failed'
    | 'response_too_large'
    | 'response_invalid'
    | 'rpc_error'
    | 'unvalidated'
    | 'wrong_ledger_index'
    | 'missing_ledger'
    | 'invalid_ledger_hash'
    | 'ledger_hash_conflict'
    | 'invalid_close_time'
    | 'invalid_transactions';

export class ValidatedLedgerCloseRpcError extends Error {
    readonly reason: ValidatedLedgerCloseRpcReason;

    constructor(reason: ValidatedLedgerCloseRpcReason, message: string) {
        super(message);
        this.name = 'ValidatedLedgerCloseRpcError';
        this.reason = reason;
    }
}

export interface ValidatedLedgerCloseRpcArgs extends JsonRpcPostArgs {
    readonly ledgerIndex: LedgerIndex;
}

/** Fetch one exact, validated ledger close from an operator-declared archive-capable endpoint. */
export async function fetchValidatedLedgerCloseRpc(
    args: ValidatedLedgerCloseRpcArgs,
    requester?: HttpRequester,
): Promise<Result<LedgerClose, ValidatedLedgerCloseRpcError>> {
    const requestedIndex = ledgerIndexToNumber(args.ledgerIndex);
    const response = await postJsonRpcRoot(args, ledgerRequestBody(requestedIndex), requester);
    if (Result.isError(response)) {
        return Result.err(mapTransportError(response.error, args.signal));
    }
    if (args.signal?.aborted === true) {
        return Result.err(new ValidatedLedgerCloseRpcError('aborted', 'ledger RPC request was aborted'));
    }
    return parseValidatedLedgerClose(response.value, args.ledgerIndex);
}

function ledgerRequestBody(ledgerIndex: number): JsonRpcRequestBody {
    return {
        method: 'ledger',
        params: [{ ledger_index: ledgerIndex, transactions: true, expand: false, accounts: false }],
    };
}

function parseValidatedLedgerClose(
    root: Record<string, unknown>,
    requestedLedgerIndex: LedgerIndex,
): Result<LedgerClose, ValidatedLedgerCloseRpcError> {
    const result = asRecord(root.result);
    if (result === null) {
        return invalid('response_invalid', 'ledger RPC result must be an object');
    }
    if (result.error !== undefined) {
        return invalid('rpc_error', 'ledger RPC returned an error');
    }
    if (result.validated !== true) {
        return invalid('unvalidated', 'ledger RPC result must be explicitly validated');
    }

    const requestedIndex = ledgerIndexToNumber(requestedLedgerIndex);
    const topLevelIndex = toUintOrNull(result.ledger_index);
    if (topLevelIndex !== requestedIndex) {
        return invalid('wrong_ledger_index', 'ledger RPC result did not match the requested ledger index');
    }
    const parsedIndex = parseLedgerIndex(topLevelIndex);
    if (Result.isError(parsedIndex)) {
        return invalid('wrong_ledger_index', 'ledger RPC result did not contain a valid ledger index');
    }

    const ledger = asRecord(result.ledger);
    if (ledger === null) {
        return invalid('missing_ledger', 'ledger RPC result must include a ledger object');
    }
    if (ledger.ledger_index !== undefined) {
        const nestedIndex = toUintOrNull(ledger.ledger_index);
        if (nestedIndex !== topLevelIndex) {
            return invalid('wrong_ledger_index', 'nested ledger index did not match the requested ledger index');
        }
    }

    const topLevelHash = parseLedgerHash(result.ledger_hash);
    if (Result.isError(topLevelHash)) {
        return invalid('invalid_ledger_hash', 'ledger RPC result must include a canonical ledger hash');
    }
    if (ledger.ledger_hash !== undefined) {
        const nestedHash = parseLedgerHash(ledger.ledger_hash);
        if (Result.isError(nestedHash)) {
            return invalid('invalid_ledger_hash', 'nested ledger hash must be canonical when present');
        }
        if (nestedHash.value !== topLevelHash.value) {
            return invalid('ledger_hash_conflict', 'nested ledger hash differed from the top-level ledger hash');
        }
    }

    const closeTimeSeconds = toUintOrNull(ledger.close_time);
    if (closeTimeSeconds === null) {
        return invalid('invalid_close_time', 'ledger RPC result must include a valid close time');
    }
    const closeTime = rippleTimeToDate(closeTimeSeconds);
    if (!Number.isFinite(closeTime.getTime())) {
        return invalid('invalid_close_time', 'ledger RPC close time was outside the supported date range');
    }

    if (!Array.isArray(ledger.transactions)) {
        return invalid('invalid_transactions', 'ledger RPC result must include a transactions array');
    }

    // The validated header carries `parent_hash`, so backfilled branches keep their ancestry for free.
    // Parsing stays lenient: a missing or malformed parent must not suppress the branch fact this
    // response corroborates, so it degrades to null and later exact-hash enrichment can fill it.
    const parsedParent = parseLedgerHash(ledger.parent_hash);
    const parentHash = Result.isError(parsedParent) ? null : parsedParent.value;

    return Result.ok({
        ledgerIndex: parsedIndex.value,
        ledgerHash: topLevelHash.value,
        closeTime,
        txnCount: ledger.transactions.length,
        parentHash,
    });
}

function mapTransportError(error: JsonRpcRootError, signal: AbortSignal | undefined): ValidatedLedgerCloseRpcError {
    if (signal?.aborted === true || isAbortCause(error)) {
        return new ValidatedLedgerCloseRpcError('aborted', 'ledger RPC request was aborted');
    }
    switch (error.kind) {
        case 'too_large':
            return new ValidatedLedgerCloseRpcError('response_too_large', 'ledger RPC response was too large');
        case 'invalid_json':
        case 'non_object':
            return new ValidatedLedgerCloseRpcError('response_invalid', 'ledger RPC response was invalid');
        case 'http_error':
        case 'stream_error':
        case 'request_failed':
            return new ValidatedLedgerCloseRpcError('request_failed', 'ledger RPC request failed');
    }
}

function isAbortCause(error: JsonRpcRootError): boolean {
    if (error.kind !== 'request_failed' && error.kind !== 'stream_error' && error.kind !== 'invalid_json') {
        return false;
    }
    return (
        typeof error.cause === 'object' &&
        error.cause !== null &&
        'name' in error.cause &&
        error.cause.name === 'AbortError'
    );
}

function invalid<T>(reason: ValidatedLedgerCloseRpcReason, message: string): Result<T, ValidatedLedgerCloseRpcError> {
    return Result.err(new ValidatedLedgerCloseRpcError(reason, message));
}
