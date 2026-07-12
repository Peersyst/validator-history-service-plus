import {
    Result,
    ledgerHashToString,
    ledgerIndexToNumber,
    parseLedgerHash,
    type LedgerHash,
    type LedgerIndex,
} from '@vhs-plus/domain';
import { asRecord, toUintOrNull } from '../value-parsers.ts';
import {
    postJsonRpcRoot,
    type HttpRequester,
    type JsonRpcPostArgs,
    type JsonRpcRequestBody,
    type JsonRpcRootError,
} from './rpc.ts';

export type LedgerParentRpcReason =
    | 'aborted'
    | 'request_failed'
    | 'response_too_large'
    | 'response_invalid'
    | 'rpc_error'
    | 'unvalidated'
    | 'missing_ledger'
    | 'wrong_ledger_index'
    | 'wrong_ledger_hash'
    | 'invalid_parent_hash';

export class LedgerParentRpcError extends Error {
    readonly reason: LedgerParentRpcReason;

    constructor(reason: LedgerParentRpcReason, message: string) {
        super(message);
        this.name = 'LedgerParentRpcError';
        this.reason = reason;
    }
}

export interface LedgerParentRpcArgs extends JsonRpcPostArgs {
    readonly ledgerIndex: LedgerIndex;
    readonly ledgerHash: LedgerHash;
}

/** The parent relationship obtained from one validated exact-hash `ledger` response. */
export interface LedgerParent {
    readonly ledgerIndex: LedgerIndex;
    readonly ledgerHash: LedgerHash;
    readonly parentHash: LedgerHash;
}

/**
 * Fetch the parent hash of one exact, validated ledger by its canonical ledger hash. The request pins
 * the ledger by `ledger_hash` and never asks for transactions: the only missing header field this
 * enrichment needs is `parent_hash`. Stream-sourced close time and transaction count stay authoritative,
 * so this adapter deliberately returns only the ancestry link.
 */
export async function fetchLedgerParentRpc(
    args: LedgerParentRpcArgs,
    requester?: HttpRequester,
): Promise<Result<LedgerParent, LedgerParentRpcError>> {
    const response = await postJsonRpcRoot(args, ledgerParentRequestBody(args.ledgerHash), requester);
    if (Result.isError(response)) {
        return Result.err(mapTransportError(response.error, args.signal));
    }
    if (args.signal?.aborted === true) {
        return Result.err(new LedgerParentRpcError('aborted', 'ledger parent RPC request was aborted'));
    }
    return parseLedgerParent(response.value, args.ledgerIndex, args.ledgerHash);
}

function ledgerParentRequestBody(ledgerHash: LedgerHash): JsonRpcRequestBody {
    return {
        method: 'ledger',
        params: [{ ledger_hash: ledgerHashToString(ledgerHash), transactions: false, expand: false }],
    };
}

function parseLedgerParent(
    root: Record<string, unknown>,
    requestedLedgerIndex: LedgerIndex,
    requestedLedgerHash: LedgerHash,
): Result<LedgerParent, LedgerParentRpcError> {
    const result = asRecord(root.result);
    if (result === null) {
        return invalid('response_invalid', 'ledger parent RPC result must be an object');
    }
    if (result.error !== undefined) {
        return invalid('rpc_error', 'ledger parent RPC returned an error');
    }
    if (result.validated !== true) {
        return invalid('unvalidated', 'ledger parent RPC result must be explicitly validated');
    }

    // The lookup is by exact hash, so the returned ledger hash must be the requested hash. A different
    // or unparseable hash means the endpoint answered about a different ledger.
    const topLevelHash = parseLedgerHash(result.ledger_hash);
    if (Result.isError(topLevelHash) || topLevelHash.value !== requestedLedgerHash) {
        return invalid('wrong_ledger_hash', 'ledger parent RPC result did not match the requested ledger hash');
    }

    const requestedIndex = ledgerIndexToNumber(requestedLedgerIndex);
    if (toUintOrNull(result.ledger_index) !== requestedIndex) {
        return invalid('wrong_ledger_index', 'ledger parent RPC result did not match the expected ledger index');
    }

    const ledger = asRecord(result.ledger);
    if (ledger === null) {
        return invalid('missing_ledger', 'ledger parent RPC result must include a ledger object');
    }
    if (ledger.ledger_hash !== undefined) {
        const nestedHash = parseLedgerHash(ledger.ledger_hash);
        if (Result.isError(nestedHash) || nestedHash.value !== requestedLedgerHash) {
            return invalid('wrong_ledger_hash', 'nested ledger hash did not match the requested ledger hash');
        }
    }
    if (ledger.ledger_index !== undefined) {
        if (toUintOrNull(ledger.ledger_index) !== requestedIndex) {
            return invalid('wrong_ledger_index', 'nested ledger index did not match the expected ledger index');
        }
    }

    const parentHash = parseLedgerHash(ledger.parent_hash);
    if (Result.isError(parentHash)) {
        return invalid('invalid_parent_hash', 'ledger parent RPC result must include a canonical parent hash');
    }

    return Result.ok({
        ledgerIndex: requestedLedgerIndex,
        ledgerHash: requestedLedgerHash,
        parentHash: parentHash.value,
    });
}

function mapTransportError(error: JsonRpcRootError, signal: AbortSignal | undefined): LedgerParentRpcError {
    if (signal?.aborted === true || isAbortCause(error)) {
        return new LedgerParentRpcError('aborted', 'ledger parent RPC request was aborted');
    }
    switch (error.kind) {
        case 'too_large':
            return new LedgerParentRpcError('response_too_large', 'ledger parent RPC response was too large');
        case 'invalid_json':
        case 'non_object':
            return new LedgerParentRpcError('response_invalid', 'ledger parent RPC response was invalid');
        case 'http_error':
        case 'stream_error':
        case 'request_failed':
            return new LedgerParentRpcError('request_failed', 'ledger parent RPC request failed');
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

function invalid<T>(reason: LedgerParentRpcReason, message: string): Result<T, LedgerParentRpcError> {
    return Result.err(new LedgerParentRpcError(reason, message));
}
