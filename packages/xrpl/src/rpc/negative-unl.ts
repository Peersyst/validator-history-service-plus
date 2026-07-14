import {
    Result,
    ledgerIndexToNumber,
    parseLedgerIndex,
    type LedgerIndex,
    type NegativeUnlEntryObservation,
} from '@vhs-plus/domain';
import { validatorMasterKeyFromHex } from '../keys.ts';
import { XrplReasonError } from '../reason-error.ts';
import { rippleTimeToDate } from '../time.ts';
import {
    asRecord,
    toNonEmptyStringOrNull,
    toNonNegativeSafeIntegerDecimalOrNull,
    toNonNegativeSafeIntegerNumberOrNull,
    toUintOrNull,
} from '../value-parsers.ts';
import {
    mapRpcTransportError,
    postJsonRpcRoot,
    type HttpRequester,
    type JsonRpcPostArgs,
    type JsonRpcRequestBody,
    type JsonRpcRootError,
} from './rpc.ts';
import { unwrapRpcResult } from './unwrap-result.ts';

/** Fixed keylet of the on-ledger NegativeUNL singleton. */
export const NEGATIVE_UNL_KEYLET_INDEX = '2E8A59AA9D3B5B186B0B9E0F62E6C02587CA74A4D778938E957B6357D364B244';

export type NegativeUnlRpcReason = 'negative_unl_rpc_failed' | 'negative_unl_rpc_invalid';

export class NegativeUnlRpcError extends XrplReasonError<NegativeUnlRpcReason> {}

/** Domain snapshot minus observedAt, the worker stamps the clock. */
export interface NegativeUnlRpcSnapshot {
    readonly ledgerIndex: LedgerIndex;
    readonly ledgerCloseTime: Date;
    readonly entries: readonly NegativeUnlEntryObservation[];
}

/** Exact validated ledger requested for one NegativeUNL snapshot. */
export interface NegativeUnlRpcArgs extends JsonRpcPostArgs {
    readonly ledgerIndex: LedgerIndex;
}

/** Fetch an exact validated ledger and the NegativeUNL singleton pinned to that same ledger index. */
export async function fetchNegativeUnlRpc(
    args: NegativeUnlRpcArgs,
    requester?: HttpRequester,
): Promise<Result<NegativeUnlRpcSnapshot, NegativeUnlRpcError>> {
    const targetLedgerIndex = ledgerIndexToNumber(args.ledgerIndex);
    const ledgerResponse = await postNegativeUnlRpc(args, ledgerRequestBody(targetLedgerIndex), requester);
    if (Result.isError(ledgerResponse)) {
        return Result.err(ledgerResponse.error);
    }

    const ledger = parseValidatedLedger(ledgerResponse.value, targetLedgerIndex);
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

function ledgerRequestBody(ledgerIndex: number): JsonRpcRequestBody {
    return {
        method: 'ledger',
        params: [{ ledger_index: ledgerIndex, transactions: false, expand: false, accounts: false }],
    };
}

function ledgerEntryRequestBody(ledgerIndex: number): JsonRpcRequestBody {
    return {
        method: 'ledger_entry',
        params: [{ index: NEGATIVE_UNL_KEYLET_INDEX, ledger_index: ledgerIndex }],
    };
}

async function postNegativeUnlRpc(
    args: JsonRpcPostArgs,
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
    targetLedgerIndex: number,
): Result<
    { readonly ledgerIndex: LedgerIndex; readonly ledgerIndexNumber: number; readonly ledgerCloseTime: Date },
    NegativeUnlRpcError
> {
    const unwrapped = unwrapRpcResult(root, {
        label: 'ledger',
        invalid: (message) => new NegativeUnlRpcError('negative_unl_rpc_invalid', message),
        failed: (message) => new NegativeUnlRpcError('negative_unl_rpc_failed', message),
    });
    if (Result.isError(unwrapped)) {
        return Result.err(unwrapped.error);
    }
    const result = unwrapped.value;

    const validated = validateOptionalValidated(
        result,
        'ledger RPC answered with unvalidated data for the exact ledger request',
    );
    if (Result.isError(validated)) {
        return Result.err(validated.error);
    }

    const ledgerIndexNumber = toUintOrNull(result.ledger_index);
    if (ledgerIndexNumber === null) {
        return invalid('ledger RPC result must include a valid ledger_index');
    }

    const ledgerIndex = parseLedgerIndex(ledgerIndexNumber);
    if (Result.isError(ledgerIndex)) {
        return invalid(ledgerIndex.error.message);
    }
    if (ledgerIndexNumber !== targetLedgerIndex) {
        return invalid('ledger RPC answered for a different ledger than the requested index');
    }

    const ledger = asRecord(result.ledger);
    if (ledger === null) {
        return invalid('ledger RPC result must include a ledger object');
    }

    if (ledger.ledger_index !== undefined) {
        const nestedLedgerIndex = parseLedgerIndexEcho(ledger.ledger_index);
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
    // entryNotFound is a valid empty answer for the NegativeUNL singleton, not an RPC failure, so it
    // is recognized before the shared envelope helper would reject the present result.error.
    const rawResult = asRecord(root.result);
    if (rawResult !== null && rawResult.error === 'entryNotFound') {
        const metadata = validatePinnedLedgerEntryMetadata(rawResult, pinnedLedgerIndex);
        if (Result.isError(metadata)) {
            return Result.err(metadata.error);
        }
        return Result.ok([]);
    }

    const unwrapped = unwrapRpcResult(root, {
        label: 'ledger_entry',
        invalid: (message) => new NegativeUnlRpcError('negative_unl_rpc_invalid', message),
        failed: (message) => new NegativeUnlRpcError('negative_unl_rpc_failed', message),
    });
    if (Result.isError(unwrapped)) {
        return Result.err(unwrapped.error);
    }
    const result = unwrapped.value;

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
    if (result.ledger_index !== undefined) {
        const echoedLedgerIndex = parseLedgerIndexEcho(result.ledger_index);
        if (echoedLedgerIndex === null) {
            return invalid('ledger_entry RPC ledger_index must be a valid integer when present');
        }
        if (echoedLedgerIndex !== pinnedLedgerIndex) {
            return invalid('ledger_entry RPC answered for a different ledger than the pinned index');
        }
    }
    return validateOptionalValidated(
        result,
        'ledger_entry RPC answered with unvalidated data for a pinned validated index',
    );
}

function parseLedgerIndexEcho(value: unknown): number | null {
    return toNonNegativeSafeIntegerNumberOrNull(value) ?? toNonNegativeSafeIntegerDecimalOrNull(value);
}

function validateOptionalValidated(
    result: Record<string, unknown>,
    message: string,
): Result<void, NegativeUnlRpcError> {
    if (result.validated === undefined) {
        return Result.ok(undefined);
    }
    return result.validated === true ? Result.ok(undefined) : invalid(message);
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
    return mapRpcTransportError(
        error,
        'negative UNL RPC response is too large',
        { failed: 'negative_unl_rpc_failed', invalid: 'negative_unl_rpc_invalid' },
        NegativeUnlRpcError,
    );
}

function invalid<T>(message: string): Result<T, NegativeUnlRpcError> {
    return Result.err(new NegativeUnlRpcError('negative_unl_rpc_invalid', message));
}
