import type { NodePublicKey, ValidatorSigningPublicKey } from '@vhs-plus/domain';

/** The public XRPL streams this observer subscribes to. */
export type StreamName = 'ledger' | 'validations' | 'manifests';

/** One WebSocket endpoint resolved for a node. The URL is connection context, never node identity. */
export interface StreamEndpoint {
    readonly nodePublicKey: NodePublicKey;
    readonly url: string;
}

/**
 * One `validationReceived` stream payload, structurally parsed from wire fields. Two values leave
 * wire shape here: `validationPublicKey` is codec-parsed because it feeds the dedup key and must be
 * total by construction, and `ledgerIndex` is coerced from the wire's decimal string so domain
 * parsers can stay strict. `masterKey` stays a raw string: the fact converter owns the
 * reject-with-diagnostic policy. `networkId` is optional chain context for app-level filtering.
 */
export interface RawValidationMessage {
    readonly validationPublicKey: ValidatorSigningPublicKey;
    readonly masterKey: string | null;
    readonly ledgerIndex: number;
    readonly ledgerHash: string;
    readonly full: boolean;
    readonly signingTime: number | null;
    readonly serverVersion: string | null;
    readonly amendments: readonly string[] | null;
    readonly flags: number | null;
    readonly baseFee: number | null;
    readonly reserveBase: number | null;
    readonly reserveInc: number | null;
    readonly cookie: string | null;
    readonly manifest: string | null;
    // The serialized signed STValidation blob (`data`), the wire's only unforgeable evidence. The
    // signature over its VAL-prefixed signing fields is verified before the message is trusted.
    readonly data: string | null;
    readonly networkId: number | null;
}

/** One `ledgerClosed` stream payload. Fee and reserve fields are parsed but ignored here. */
export interface RawLedgerClosedMessage {
    readonly ledgerIndex: number;
    readonly ledgerHash: string;
    readonly ledgerTime: number;
    readonly txnCount: number;
    readonly feeBase: number | null;
    readonly reserveBase: number | null;
    readonly reserveInc: number | null;
    readonly networkId: number | null;
}

/** One `manifestReceived` stream payload. `signingKey` is absent on revocation manifests. */
export interface RawManifestMessage {
    readonly masterKey: string;
    readonly seq: number;
    readonly signingKey: string | null;
    readonly domain: string | null;
    readonly manifest: string | null;
    readonly networkId: number | null;
}

/** A stream message the fact dispatcher can convert, narrowed by `type`. */
export type XrplStreamMessage =
    | { readonly type: 'validation'; readonly raw: RawValidationMessage }
    | { readonly type: 'ledger'; readonly raw: RawLedgerClosedMessage }
    | { readonly type: 'manifest'; readonly raw: RawManifestMessage };
