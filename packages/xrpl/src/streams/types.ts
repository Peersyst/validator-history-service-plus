import type { ManifestSequence, ValidatorSigningPublicKey } from '@vhs-plus/domain';

/** The public XRPL streams this observer subscribes to. */
export type StreamName = 'ledger' | 'validations' | 'manifests';

/**
 * One `validationReceived` stream payload, structurally parsed from wire fields. Two values leave
 * wire shape here: `validationPublicKey` is codec-parsed because it feeds the dedup key and must be
 * total by construction, and `ledgerIndex` is coerced from the wire's decimal string so domain
 * parsers can stay strict. `masterKey` stays a raw string: the fact converter owns the
 * reject-with-diagnostic policy. `networkId` is optional chain context for app-level filtering.
 *
 * This carries only the fields the pipeline needs BEFORE signature verification: the dedup key inputs,
 * the envelope cross-check inputs, the attached manifest, the signed blob, and chain context. The
 * relayer-editable JSON echoes of signed data (signing time, server version, amendments, flags, fees,
 * cookie) are deliberately NOT carried: those values are authoritative only when decoded from the
 * verified STValidation blob, so they live on VerifiedValidation. Reintroducing them here would let a
 * consumer read a poisonable echo where the compiler cannot tell it apart from the verified value.
 */
export interface RawValidationMessage {
    readonly validationPublicKey: ValidatorSigningPublicKey;
    readonly masterKey: string | null;
    readonly ledgerIndex: number;
    readonly ledgerHash: string;
    readonly full: boolean;
    readonly manifest: string | null;
    // The serialized signed STValidation blob (`data`), the wire's only unforgeable evidence. The
    // signature over its VAL-prefixed signing fields is verified before the message is trusted.
    readonly data: string | null;
    readonly networkId: number | null;
}

/**
 * One `ledgerClosed` stream payload. Fee and reserve parameters are deliberately not carried. The
 * observer records ledger close facts, not the chain's economic parameters.
 */
export interface RawLedgerClosedMessage {
    readonly ledgerIndex: number;
    readonly ledgerHash: string;
    readonly ledgerTime: number;
    readonly txnCount: number;
    readonly networkId: number | null;
}

interface RawManifestClaims {
    readonly masterKey: string | null;
    readonly seq: ManifestSequence | null;
    readonly signingKey: string | null;
    readonly domain: string | null;
    readonly networkId: number | null;
}

/** A signed blob whose verified contents are authoritative. Outer fields are optional claims. */
export interface RawBlobManifestMessage extends RawManifestClaims {
    readonly kind: 'blob';
    readonly manifest: string;
}

/** A blobless stream claim, which must carry the structured fields needed for persistence. */
export interface RawFieldsManifestMessage extends Omit<RawManifestClaims, 'masterKey' | 'seq'> {
    readonly kind: 'fields';
    readonly masterKey: string;
    readonly seq: ManifestSequence;
    readonly manifest: null;
}

export type RawManifestMessage = RawBlobManifestMessage | RawFieldsManifestMessage;

/** A stream message the fact dispatcher can convert, narrowed by `type`. */
export type XrplStreamMessage =
    | { readonly type: 'validation'; readonly raw: RawValidationMessage }
    | { readonly type: 'ledger'; readonly raw: RawLedgerClosedMessage }
    | { readonly type: 'manifest'; readonly raw: RawManifestMessage };
