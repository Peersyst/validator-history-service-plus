import { EventEmitter } from 'node:events';
import { afterEach, describe, expect, it, jest } from '@jest/globals';
import { parseNodePublicKey, Result, type NodePublicKey } from '@vhs-plus/domain';
import type WebSocket from 'ws';
import {
    createXrplStreamClient,
    type ConnectedXrplStream,
    type XrplStreamConnectOutcome,
} from '../../src/streams/client.ts';
import {
    buildServerInfoMessage,
    SERVER_INFO_ID,
    type StreamIdentityFailureReason,
} from '../../src/streams/server-info.ts';
import { buildSubscribeMessage, SUBSCRIBE_ID } from '../../src/streams/subscribe.ts';
import { ledgerClosed, subscribeSuccessResponse } from './fixtures.ts';

function nodeKey(fill: number): NodePublicKey {
    const result = parseNodePublicKey(Buffer.from(new Uint8Array(33).fill(fill)).toString('base64'));
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

const EXPECTED_NODE_KEY = nodeKey(2);
const OTHER_NODE_KEY = nodeKey(3);

/** The captured ledger frame re-stamped with a foreign network id, the only field under test. */
const otherNetworkLedgerClosed = { ...ledgerClosed, network_id: 1 };

function serverInfoSuccessResponse(nodePublicKey: NodePublicKey = EXPECTED_NODE_KEY, networkId: number | null = 0) {
    return {
        id: SERVER_INFO_ID,
        type: 'response',
        status: 'success',
        result: { info: { pubkey_node: nodePublicKey, ...(networkId === null ? {} : { network_id: networkId }) } },
    };
}

class FakeWebSocket extends EventEmitter {
    static instances: FakeWebSocket[] = [];
    readonly url: string;
    readonly options: unknown;
    sent: string[] = [];
    closed: Array<{ code?: number | undefined; reason?: string | undefined }> = [];
    terminated = 0;

    constructor(url: string, options?: unknown) {
        super();
        this.url = url;
        this.options = options;
        FakeWebSocket.instances.push(this);
    }

    send(data: string): void {
        this.sent.push(data);
    }

    close(code?: number, reason?: string): void {
        this.closed.push({ code, reason });
    }

    terminate(): void {
        this.terminated++;
    }
}

interface Callbacks {
    messages: unknown[];
    closes: Array<{ code: number; reason: string }>;
    errors: Error[];
}

function connectWithFake(
    overrides: {
        signal?: AbortSignal;
        connectTimeoutMs?: number;
        expectedNodeKey?: NodePublicKey;
        expectedNetworkId?: number | null;
    } = {},
) {
    FakeWebSocket.instances = [];
    const client = createXrplStreamClient({
        connectTimeoutMs: overrides.connectTimeoutMs ?? 5000,
        WebSocketImpl: FakeWebSocket as unknown as typeof WebSocket,
    });
    const callbacks: Callbacks = { messages: [], closes: [], errors: [] };
    const promise = client.connect({
        url: 'wss://203.0.113.7:51233',
        expectedNodeKey: overrides.expectedNodeKey ?? EXPECTED_NODE_KEY,
        expectedNetworkId: overrides.expectedNetworkId === undefined ? 0 : overrides.expectedNetworkId,
        signal: overrides.signal ?? new AbortController().signal,
        onMessage: (json) => callbacks.messages.push(json),
        onClose: (event) => callbacks.closes.push(event),
        onError: (error) => callbacks.errors.push(error),
    });
    const socket = FakeWebSocket.instances[0];
    if (socket === undefined) {
        throw new Error('expected a socket to be constructed');
    }
    return { promise, socket, callbacks };
}

function identify(socket: FakeWebSocket, nodePublicKey: NodePublicKey = EXPECTED_NODE_KEY): void {
    socket.emit('open');
    socket.emit('message', JSON.stringify(serverInfoSuccessResponse(nodePublicKey)));
}

async function subscribe(
    socket: FakeWebSocket,
    promise: Promise<XrplStreamConnectOutcome>,
): Promise<ConnectedXrplStream> {
    identify(socket);
    socket.emit('message', JSON.stringify(subscribeSuccessResponse));
    const outcome = await promise;
    if (outcome.kind !== 'connected') {
        throw outcome.error;
    }
    return outcome.stream;
}

describe('createXrplStreamClient', () => {
    afterEach(() => {
        jest.useRealTimers();
    });

    it('sends server_info first, then subscribe with a distinct request id only after identity matches', async () => {
        const { promise, socket } = connectWithFake();

        socket.emit('open');
        expect(socket.sent).toEqual([buildServerInfoMessage(SERVER_INFO_ID)]);
        expect(socket.options).toEqual({ handshakeTimeout: 5000 });
        expect(SERVER_INFO_ID).not.toBe(SUBSCRIBE_ID);

        socket.emit('message', JSON.stringify(serverInfoSuccessResponse()));
        expect(socket.sent).toEqual([buildServerInfoMessage(SERVER_INFO_ID), buildSubscribeMessage(SUBSCRIBE_ID)]);

        socket.emit('message', JSON.stringify(subscribeSuccessResponse));
        await promise;
    });

    it('resolves only after identity and subscribe acknowledgements both arrive', async () => {
        const { promise, socket } = connectWithFake();
        let resolved = false;
        const tracked = promise.then((connected) => {
            resolved = true;
            return connected;
        });

        socket.emit('open');
        socket.emit('message', JSON.stringify(serverInfoSuccessResponse()));
        await Promise.resolve();
        expect(resolved).toBe(false);

        socket.emit('message', JSON.stringify(subscribeSuccessResponse));
        const outcome = await tracked;
        expect(outcome.kind).toBe('connected');
        if (outcome.kind !== 'connected') {
            throw outcome.error;
        }
        expect(outcome.stream.url).toBe('wss://203.0.113.7:51233');
    });

    it('drops notifications before verified subscribe and delivers only active stream messages', async () => {
        const { promise, socket, callbacks } = connectWithFake();

        socket.emit('open');
        socket.emit('message', JSON.stringify(ledgerClosed));
        socket.emit('message', JSON.stringify(serverInfoSuccessResponse()));
        socket.emit('message', JSON.stringify(ledgerClosed));
        expect(callbacks.messages).toEqual([]);

        socket.emit('message', JSON.stringify(subscribeSuccessResponse));
        await promise;
        socket.emit('message', JSON.stringify(ledgerClosed));

        expect(callbacks.messages).toEqual([ledgerClosed]);
    });

    it('parses stream JSON once and delivers it after subscription', async () => {
        const { promise, socket, callbacks } = connectWithFake();
        await subscribe(socket, promise);

        socket.emit('message', JSON.stringify(ledgerClosed));

        expect(callbacks.messages).toEqual([ledgerClosed]);
    });

    it('hands unparseable active frames through as raw strings so the parser layer can reject them', async () => {
        const { promise, socket, callbacks } = connectWithFake();
        await subscribe(socket, promise);

        socket.emit('message', 'not json {');

        expect(callbacks.messages).toEqual(['not json {']);
        expect(callbacks.errors).toEqual([]);
    });

    it('fires close and error callbacks after subscription', async () => {
        const { promise, socket, callbacks } = connectWithFake();
        await subscribe(socket, promise);

        socket.emit('error', new Error('socket exploded'));
        socket.emit('close', 1006, Buffer.from('abnormal'));

        expect(callbacks.errors.map((error) => error.message)).toEqual(['socket exploded']);
        expect(callbacks.closes).toEqual([{ code: 1006, reason: 'abnormal' }]);
    });

    it('returns a connect failure when the socket closes before identity succeeds', async () => {
        const { promise, socket } = connectWithFake();

        socket.emit('open');
        socket.emit('close', 1008, Buffer.from('policy'));

        await expect(promise).resolves.toMatchObject({
            kind: 'connect-failed',
            error: { message: 'socket closed before identity (code 1008)' },
        });
        expect(socket.terminated).toBe(1);
    });

    it.each<{
        readonly name: string;
        readonly response: unknown;
        readonly reason: StreamIdentityFailureReason;
    }>([
        {
            name: 'missing',
            response: { id: SERVER_INFO_ID, type: 'response', status: 'success', result: { info: {} } },
            reason: 'node_identity_missing',
        },
        {
            name: 'malformed',
            response: {
                id: SERVER_INFO_ID,
                type: 'response',
                status: 'success',
                result: { info: { pubkey_node: 'not-a-node-key' } },
            },
            reason: 'node_identity_invalid',
        },
        {
            name: 'mismatched',
            response: serverInfoSuccessResponse(OTHER_NODE_KEY),
            reason: 'node_identity_mismatch',
        },
        {
            name: 'invalid network id',
            response: {
                id: SERVER_INFO_ID,
                type: 'response',
                status: 'success',
                result: { info: { pubkey_node: EXPECTED_NODE_KEY, network_id: '1' } },
            },
            reason: 'network_id_invalid',
        },
    ])('$name identity never sends subscribe and terminates the socket', async ({ response, reason }) => {
        const { promise, socket } = connectWithFake();

        socket.emit('open');
        socket.emit('message', JSON.stringify(response));

        await expect(promise).resolves.toMatchObject({ kind: 'identity-failed', reason });
        expect(socket.sent).toEqual([buildServerInfoMessage(SERVER_INFO_ID)]);
        expect(socket.terminated).toBe(1);
    });

    it('rejects a mismatched server_info network before subscribe and reports both ids', async () => {
        const { promise, socket } = connectWithFake({ expectedNetworkId: 0 });

        socket.emit('open');
        socket.emit('message', JSON.stringify(serverInfoSuccessResponse(EXPECTED_NODE_KEY, 1)));

        await expect(promise).resolves.toMatchObject({
            kind: 'network-mismatch',
            expectedNetworkId: 0,
            actualNetworkId: 1,
        });
        expect(socket.sent).toEqual([buildServerInfoMessage(SERVER_INFO_ID)]);
        expect(socket.terminated).toBe(1);
    });

    it('accepts any server_info network when network filtering is disabled', async () => {
        const { promise, socket } = connectWithFake({ expectedNetworkId: null });

        socket.emit('open');
        socket.emit('message', JSON.stringify(serverInfoSuccessResponse(EXPECTED_NODE_KEY, 1)));
        expect(socket.sent).toEqual([buildServerInfoMessage(SERVER_INFO_ID), buildSubscribeMessage(SUBSCRIBE_ID)]);

        socket.emit('message', JSON.stringify(subscribeSuccessResponse));

        await expect(promise).resolves.toMatchObject({ kind: 'connected' });
        expect(socket.terminated).toBe(0);
    });

    it('keeps a missing server_info network id compatible', async () => {
        const { promise, socket } = connectWithFake({ expectedNetworkId: 0 });

        socket.emit('open');
        socket.emit('message', JSON.stringify(serverInfoSuccessResponse(EXPECTED_NODE_KEY, null)));
        socket.emit('message', JSON.stringify(subscribeSuccessResponse));

        await expect(promise).resolves.toMatchObject({ kind: 'connected' });
    });

    it('rejects a wrong-network frame that arrives between identity and the subscribe acknowledgement', async () => {
        const { promise, socket } = connectWithFake({ expectedNetworkId: 0 });

        socket.emit('open');
        socket.emit('message', JSON.stringify(serverInfoSuccessResponse(EXPECTED_NODE_KEY, null)));
        expect(socket.sent).toEqual([buildServerInfoMessage(SERVER_INFO_ID), buildSubscribeMessage(SUBSCRIBE_ID)]);

        socket.emit('message', JSON.stringify(otherNetworkLedgerClosed));
        socket.emit('message', JSON.stringify(subscribeSuccessResponse));

        await expect(promise).resolves.toMatchObject({
            kind: 'network-mismatch',
            expectedNetworkId: 0,
            actualNetworkId: 1,
        });
        expect(socket.terminated).toBe(1);
    });

    it('accepts a pre-acknowledgement frame from any network when network filtering is disabled', async () => {
        const { promise, socket, callbacks } = connectWithFake({ expectedNetworkId: null });

        socket.emit('open');
        socket.emit('message', JSON.stringify(serverInfoSuccessResponse(EXPECTED_NODE_KEY, null)));
        socket.emit('message', JSON.stringify(otherNetworkLedgerClosed));
        socket.emit('message', JSON.stringify(subscribeSuccessResponse));

        await expect(promise).resolves.toMatchObject({ kind: 'connected' });
        expect(socket.terminated).toBe(0);
        expect(callbacks.messages).toEqual([]);
    });

    it('never treats a frame received before identity verification as mismatch evidence', async () => {
        const { promise, socket } = connectWithFake({ expectedNetworkId: 0 });

        socket.emit('open');
        socket.emit('message', JSON.stringify(otherNetworkLedgerClosed));
        socket.emit('message', JSON.stringify(serverInfoSuccessResponse(EXPECTED_NODE_KEY, null)));
        socket.emit('message', JSON.stringify(subscribeSuccessResponse));

        await expect(promise).resolves.toMatchObject({ kind: 'connected' });
        expect(socket.terminated).toBe(0);
    });

    it('keeps identity rejection distinct from subscribe rejection', async () => {
        const identity = connectWithFake();
        identity.socket.emit('open');
        identity.socket.emit('message', JSON.stringify({ id: SERVER_INFO_ID, type: 'response', status: 'error' }));
        await expect(identity.promise).resolves.toMatchObject({
            kind: 'identity-failed',
            reason: 'node_identity_rejected',
        });
        expect(identity.socket.sent).toEqual([buildServerInfoMessage(SERVER_INFO_ID)]);
        expect(identity.socket.terminated).toBe(1);

        const subscribeAttempt = connectWithFake();
        identify(subscribeAttempt.socket);
        subscribeAttempt.socket.emit(
            'message',
            JSON.stringify({ id: SUBSCRIBE_ID, type: 'response', status: 'error' }),
        );
        await expect(subscribeAttempt.promise).resolves.toMatchObject({
            kind: 'subscribe-failed',
            reason: 'rejected',
        });
        expect(subscribeAttempt.socket.terminated).toBe(1);
    });

    it('returns an identity failure when identity never arrives within the remaining original connect budget', async () => {
        jest.useFakeTimers();
        const { promise, socket } = connectWithFake({ connectTimeoutMs: 100 });
        let outcome: XrplStreamConnectOutcome | undefined;
        void promise.then((result) => {
            outcome = result;
        });

        await jest.advanceTimersByTimeAsync(40);
        socket.emit('open');
        await jest.advanceTimersByTimeAsync(59);
        expect(outcome).toBeUndefined();

        await jest.advanceTimersByTimeAsync(1);
        expect(outcome).toMatchObject({
            kind: 'identity-failed',
            reason: 'node_identity_timeout',
        });
        expect(socket.terminated).toBe(1);
    });

    it('spends one budget across handshake, identity, and subscribe rather than restarting per stage', async () => {
        jest.useFakeTimers();
        const { promise, socket } = connectWithFake({ connectTimeoutMs: 100 });
        let outcome: XrplStreamConnectOutcome | undefined;
        void promise.then((result) => {
            outcome = result;
        });

        await jest.advanceTimersByTimeAsync(40);
        socket.emit('open');
        await jest.advanceTimersByTimeAsync(30);
        socket.emit('message', JSON.stringify(serverInfoSuccessResponse()));

        await jest.advanceTimersByTimeAsync(29);
        expect(outcome).toBeUndefined();
        await jest.advanceTimersByTimeAsync(1);

        expect(outcome).toMatchObject({ kind: 'subscribe-failed', reason: 'timeout' });
        expect(socket.terminated).toBe(1);
    });

    it('settles as a subscribe failure and ignores a matching success frame that immediately follows', async () => {
        const { promise, socket } = connectWithFake();

        identify(socket);
        socket.emit('message', JSON.stringify({ id: SUBSCRIBE_ID, type: 'response', status: 'error' }));
        socket.emit('message', JSON.stringify(subscribeSuccessResponse));

        await expect(promise).resolves.toMatchObject({ kind: 'subscribe-failed', reason: 'rejected' });
        expect(socket.terminated).toBe(1);
    });

    it('does not subscribe when an identity success frame arrives after the identity timeout', async () => {
        jest.useFakeTimers();
        const { promise, socket } = connectWithFake({ connectTimeoutMs: 20 });
        let outcome: XrplStreamConnectOutcome | undefined;
        void promise.then((result) => {
            outcome = result;
        });

        socket.emit('open');
        await jest.advanceTimersByTimeAsync(20);
        socket.emit('message', JSON.stringify(serverInfoSuccessResponse()));
        await jest.advanceTimersByTimeAsync(0);

        expect(outcome).toMatchObject({ kind: 'identity-failed', reason: 'node_identity_timeout' });
        expect(socket.sent).toEqual([buildServerInfoMessage(SERVER_INFO_ID)]);
        expect(socket.terminated).toBe(1);
    });

    it('does not connect when a success frame arrives after an external abort', async () => {
        const controller = new AbortController();
        const { promise, socket } = connectWithFake({ signal: controller.signal });

        identify(socket);
        controller.abort();
        socket.emit('message', JSON.stringify(subscribeSuccessResponse));

        await expect(promise).resolves.toMatchObject({
            kind: 'connect-failed',
            error: { message: 'stream connect aborted' },
        });
        expect(socket.terminated).toBe(1);
    });

    it('terminates the socket when the connect attempt is aborted', async () => {
        const controller = new AbortController();
        const { promise, socket } = connectWithFake({ signal: controller.signal });

        socket.emit('open');
        controller.abort();

        await expect(promise).resolves.toMatchObject({
            kind: 'connect-failed',
            error: { message: 'stream connect aborted' },
        });
        expect(socket.terminated).toBe(1);
    });

    it('exposes close on the connected stream', async () => {
        const { promise, socket } = connectWithFake();
        const connected = await subscribe(socket, promise);

        connected.close(1000, 'done');

        expect(socket.closed).toEqual([{ code: 1000, reason: 'done' }]);
    });

    it('stops delivering messages synchronously when the connected stream closes', async () => {
        const { promise, socket, callbacks } = connectWithFake();
        const connected = await subscribe(socket, promise);

        connected.close(1000, 'shutdown');
        // The underlying close event has not fired yet, but the adapter must already be quiescent.
        socket.emit('message', JSON.stringify(ledgerClosed));

        expect(socket.closed).toEqual([{ code: 1000, reason: 'shutdown' }]);
        expect(callbacks.messages).toEqual([]);
    });
});
