import { parseLedgerHash, parseLedgerIndex, Result, type LedgerClose } from '@vhs-plus/domain';
import type { FactType, FactForType } from '@vhs-plus/facts';
import { rippleTimeToDate, type XrplStreamMessage } from '@vhs-plus/xrpl';
import { LEDGER_CLOSED_STREAM_TYPE, networkMismatched, reject, type RejectionContext } from './diagnostics.ts';

/** Outcome of normalizing one parsed ledger stream message before observer corroboration. */
export type LedgerMessageToCloseResult =
    | { readonly kind: 'close'; readonly close: LedgerClose }
    | { readonly kind: 'rejected'; readonly fact: FactForType<typeof FactType.collectorEvent> };

/** Normalize one parsed ledger stream message without claiming that its branch is corroborated. */
export function streamLedgerMessageToClose(
    args: RejectionContext & {
        readonly message: Extract<XrplStreamMessage, { readonly type: 'ledger' }>;
        readonly expectedNetworkId: number | null;
    },
): LedgerMessageToCloseResult {
    const raw = args.message.raw;
    if (networkMismatched(raw.networkId, args.expectedNetworkId)) {
        return { kind: 'rejected', fact: reject(args, LEDGER_CLOSED_STREAM_TYPE, 'network_id_mismatch') };
    }
    const ledgerIndex = parseLedgerIndex(raw.ledgerIndex);
    if (Result.isError(ledgerIndex)) {
        return { kind: 'rejected', fact: reject(args, LEDGER_CLOSED_STREAM_TYPE, 'invalid_ledger_index') };
    }
    const ledgerHash = parseLedgerHash(raw.ledgerHash.toUpperCase());
    if (Result.isError(ledgerHash)) {
        return { kind: 'rejected', fact: reject(args, LEDGER_CLOSED_STREAM_TYPE, 'invalid_ledger_hash') };
    }

    return {
        kind: 'close',
        close: {
            ledgerIndex: ledgerIndex.value,
            closeTime: rippleTimeToDate(raw.ledgerTime),
            ledgerHash: ledgerHash.value,
            txnCount: raw.txnCount,
        },
    };
}
