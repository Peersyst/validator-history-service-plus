import { parseNodePublicKey, Result, type NodePublicKey } from '@vhs-plus/domain';
import { asRecord, toNonNegativeSafeIntegerNumberOrNull } from '../value-parsers.ts';

/** The request id reserved for the pre-subscribe public `server_info` identity check. */
export const SERVER_INFO_ID = 2;

/** Closed reasons an opened socket can fail the node-identity admission stage. */
export type StreamIdentityFailureReason =
    | 'node_identity_missing'
    | 'node_identity_invalid'
    | 'node_identity_rejected'
    | 'node_identity_timeout'
    | 'node_identity_mismatch'
    | 'network_id_invalid';

const identityFailureMessage: Record<StreamIdentityFailureReason, string> = {
    node_identity_missing: 'server_info response is missing the node public key',
    node_identity_invalid: 'server_info returned an invalid node public key',
    node_identity_rejected: 'server_info request was rejected',
    node_identity_timeout: 'server_info identity check timed out',
    node_identity_mismatch: 'server_info node public key does not match the crawl claim',
    network_id_invalid: 'server_info returned an invalid network id',
};

/** Typed expected failure from the pre-subscribe node-identity admission stage. */
export class StreamIdentityError extends Error {
    readonly _tag = 'StreamIdentityError' as const;

    constructor(readonly reason: StreamIdentityFailureReason) {
        super(identityFailureMessage[reason]);
        this.name = 'StreamIdentityError';
    }
}

/** Parsed outcome for one frame while waiting for the matching `server_info` response. */
export type ParseServerInfoResponseResult =
    | { readonly kind: 'ignored' }
    | { readonly kind: 'accepted'; readonly nodePublicKey: NodePublicKey; readonly networkId: number | null }
    | { readonly kind: 'rejected'; readonly error: StreamIdentityError };

/** Serialize the public `server_info` request used to compare the endpoint's self-reported node key. */
export function buildServerInfoMessage(id: number = SERVER_INFO_ID): string {
    return JSON.stringify({ id, command: 'server_info' });
}

/**
 * Parse only the response matching this identity request. Unrelated notifications and responses are
 * ignored so they cannot become active stream messages before identity and subscribe both succeed.
 */
export function parseServerInfoResponse(json: unknown, id: number = SERVER_INFO_ID): ParseServerInfoResponseResult {
    const response = asRecord(json);
    if (response === null || response.id !== id) {
        return { kind: 'ignored' };
    }
    if (response.type !== 'response' || response.status !== 'success') {
        return { kind: 'rejected', error: new StreamIdentityError('node_identity_rejected') };
    }

    const result = asRecord(response.result);
    const info = result === null ? null : asRecord(result.info);
    if (info === null || info.pubkey_node === undefined) {
        return { kind: 'rejected', error: new StreamIdentityError('node_identity_missing') };
    }
    const nodePublicKey = parseNodePublicKey(info.pubkey_node);
    if (Result.isError(nodePublicKey)) {
        return { kind: 'rejected', error: new StreamIdentityError('node_identity_invalid') };
    }
    const networkId = toNonNegativeSafeIntegerNumberOrNull(info.network_id);
    if (info.network_id !== undefined && networkId === null) {
        return { kind: 'rejected', error: new StreamIdentityError('network_id_invalid') };
    }
    return { kind: 'accepted', nodePublicKey: nodePublicKey.value, networkId };
}
