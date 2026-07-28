import { describe, expect, it } from '@jest/globals';
import { nodePublicKeyToString, parseNodePublicKey, Result } from '@vhs-plus/domain';
import { buildServerInfoMessage, parseServerInfoResponse, SERVER_INFO_ID } from '../../src/streams/server-info.ts';
import { SUBSCRIBE_ID } from '../../src/streams/subscribe.ts';

const nodeKeyBytes = new Uint8Array(33).fill(2);
const nodeKeyBase64 = Buffer.from(nodeKeyBytes).toString('base64');
const parsedNodeKey = parseNodePublicKey(nodeKeyBase64);
if (Result.isError(parsedNodeKey)) {
    throw parsedNodeKey.error;
}

describe('server_info identity protocol', () => {
    it('serializes a public server_info request with an id distinct from subscribe', () => {
        expect(buildServerInfoMessage()).toBe(JSON.stringify({ id: SERVER_INFO_ID, command: 'server_info' }));
        expect(SERVER_INFO_ID).not.toBe(SUBSCRIBE_ID);
    });

    it('ignores notifications and responses for another request id', () => {
        expect(parseServerInfoResponse({ type: 'ledgerClosed', ledger_index: 1 })).toEqual({ kind: 'ignored' });
        expect(parseServerInfoResponse({ id: SUBSCRIBE_ID, type: 'response', status: 'success', result: {} })).toEqual({
            kind: 'ignored',
        });
    });

    it('canonically parses the returned node key', () => {
        const result = parseServerInfoResponse({
            id: SERVER_INFO_ID,
            type: 'response',
            status: 'success',
            result: { info: { pubkey_node: nodeKeyBase64 } },
        });

        expect(result).toEqual({ kind: 'accepted', nodePublicKey: parsedNodeKey.value, networkId: null });
        if (result.kind !== 'accepted') {
            throw new Error('expected server_info identity to parse');
        }
        expect(nodePublicKeyToString(result.nodePublicKey)).toBe(parsedNodeKey.value);
    });

    it('parses UInt32 network ids and rejects malformed or out-of-range values', () => {
        for (const networkId of [1, 0xffffffff]) {
            expect(
                parseServerInfoResponse({
                    id: SERVER_INFO_ID,
                    type: 'response',
                    status: 'success',
                    result: { info: { pubkey_node: nodeKeyBase64, network_id: networkId } },
                }),
            ).toMatchObject({ kind: 'accepted', networkId });
        }
        for (const networkId of ['1', 0x100000000]) {
            expect(
                parseServerInfoResponse({
                    id: SERVER_INFO_ID,
                    type: 'response',
                    status: 'success',
                    result: { info: { pubkey_node: nodeKeyBase64, network_id: networkId } },
                }),
            ).toMatchObject({ kind: 'rejected', error: { reason: 'network_id_invalid' } });
        }
    });

    it.each([
        {
            name: 'rejected response',
            response: { id: SERVER_INFO_ID, type: 'response', status: 'error' },
            reason: 'node_identity_rejected',
        },
        {
            name: 'missing key',
            response: { id: SERVER_INFO_ID, type: 'response', status: 'success', result: { info: {} } },
            reason: 'node_identity_missing',
        },
        {
            name: 'invalid key',
            response: {
                id: SERVER_INFO_ID,
                type: 'response',
                status: 'success',
                result: { info: { pubkey_node: 'invalid' } },
            },
            reason: 'node_identity_invalid',
        },
    ])('returns a typed reason for $name', ({ response, reason }) => {
        expect(parseServerInfoResponse(response)).toMatchObject({
            kind: 'rejected',
            error: { _tag: 'StreamIdentityError', reason },
        });
    });
});
