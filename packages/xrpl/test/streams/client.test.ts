import { EventEmitter } from 'node:events';
import { afterEach, describe, expect, it, jest } from '@jest/globals';
import type WebSocket from 'ws';
import { createXrplStreamClient, StreamSubscribeError, type ConnectedXrplStream } from '../../src/streams/client.ts';
import { buildSubscribeMessage, SUBSCRIBE_ID } from '../../src/streams/subscribe.ts';
import { ledgerClosed, subscribeSuccessResponse } from './fixtures.ts';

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
    subscribed: number;
    messages: unknown[];
    closes: Array<{ code: number; reason: string }>;
    errors: Error[];
}

function connectWithFake(overrides: { signal?: AbortSignal; connectTimeoutMs?: number } = {}) {
    FakeWebSocket.instances = [];
    const client = createXrplStreamClient({
        connectTimeoutMs: overrides.connectTimeoutMs ?? 5000,
        WebSocketImpl: FakeWebSocket as unknown as typeof WebSocket,
    });
    const callbacks: Callbacks = { subscribed: 0, messages: [], closes: [], errors: [] };
    const promise = client.connect({
        url: 'wss://203.0.113.7:51233',
        signal: overrides.signal ?? new AbortController().signal,
        onSubscribed: () => callbacks.subscribed++,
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

async function subscribe(socket: FakeWebSocket, promise: Promise<ConnectedXrplStream>): Promise<ConnectedXrplStream> {
    socket.emit('open');
    socket.emit('message', JSON.stringify(subscribeSuccessResponse));
    return promise;
}

describe('createXrplStreamClient', () => {
    afterEach(() => {
        jest.useRealTimers();
    });

    it('sends the subscribe command as soon as the socket opens', async () => {
        const { promise, socket } = connectWithFake();

        socket.emit('open');
        expect(socket.sent).toEqual([buildSubscribeMessage(SUBSCRIBE_ID)]);
        expect(socket.options).toEqual({ handshakeTimeout: 5000 });

        socket.emit('message', JSON.stringify(subscribeSuccessResponse));
        await promise;
    });

    it('resolves only after the subscribe acknowledgement arrives', async () => {
        const { promise, socket, callbacks } = connectWithFake();
        let resolved = false;
        const tracked = promise.then((connected) => {
            resolved = true;
            return connected;
        });

        socket.emit('open');
        await Promise.resolve();
        expect(resolved).toBe(false);
        expect(callbacks.subscribed).toBe(0);

        socket.emit('message', JSON.stringify(subscribeSuccessResponse));
        const connected = await tracked;
        expect(connected.url).toBe('wss://203.0.113.7:51233');
        expect(callbacks.subscribed).toBe(1);
    });

    it('parses stream JSON once and delivers it after subscription', async () => {
        const { promise, socket, callbacks } = connectWithFake();
        await subscribe(socket, promise);

        socket.emit('message', JSON.stringify(ledgerClosed));

        expect(callbacks.messages).toEqual([ledgerClosed]);
    });

    it('hands unparseable frames through as raw strings so the parser layer can reject them', async () => {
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

        expect(callbacks.errors.map((e) => e.message)).toEqual(['socket exploded']);
        expect(callbacks.closes).toEqual([{ code: 1006, reason: 'abnormal' }]);
    });

    it('rejects when the socket closes before subscribe succeeds', async () => {
        const { promise, socket } = connectWithFake();

        socket.emit('open');
        socket.emit('close', 1008, Buffer.from('policy'));

        await expect(promise).rejects.toThrow('socket closed before subscribe (code 1008)');
        expect(socket.terminated).toBe(1);
    });

    it('rejects when the node answers the subscribe command with an error', async () => {
        const { promise, socket } = connectWithFake();

        socket.emit('open');
        socket.emit('message', JSON.stringify({ id: SUBSCRIBE_ID, type: 'response', status: 'error' }));

        await expect(promise).rejects.toThrow(StreamSubscribeError);
        expect(socket.terminated).toBe(1);
    });

    it('rejects when the subscribe acknowledgement never arrives within the timeout', async () => {
        const { promise, socket } = connectWithFake({ connectTimeoutMs: 10 });

        socket.emit('open');

        await expect(promise).rejects.toThrow(StreamSubscribeError);
        expect(socket.terminated).toBe(1);
    });

    it('spends one connect budget across a slow handshake and a slow subscribe, settling once (not ~2x)', async () => {
        jest.useFakeTimers();
        const { promise, socket, callbacks } = connectWithFake({ connectTimeoutMs: 100 });
        let outcome: Error | undefined;
        promise.catch((error: Error) => {
            outcome = error;
        });

        // Slow handshake: open arrives 40ms into the shared budget.
        await jest.advanceTimersByTimeAsync(40);
        socket.emit('open');

        // Slow subscribe: the acknowledgement never comes. The leftover 60ms is all the subscribe phase
        // gets. The additive-timeout bug would arm a fresh 100ms timer here and not settle until t=140.
        await jest.advanceTimersByTimeAsync(59);
        expect(outcome).toBeUndefined();

        await jest.advanceTimersByTimeAsync(1);
        expect(outcome).toBeInstanceOf(StreamSubscribeError);
        expect(socket.terminated).toBe(1);
        expect(callbacks.subscribed).toBe(0);
    });

    it('settles as rejected on an error frame and ignores a success frame that immediately follows', async () => {
        const { promise, socket, callbacks } = connectWithFake();

        socket.emit('open');
        socket.emit('message', JSON.stringify({ id: SUBSCRIBE_ID, type: 'response', status: 'error' }));
        socket.emit('message', JSON.stringify(subscribeSuccessResponse));

        await expect(promise).rejects.toThrow(StreamSubscribeError);
        expect(callbacks.subscribed).toBe(0);
        expect(socket.terminated).toBe(1);
    });

    it('does not fire onSubscribed when a success frame arrives after the subscribe timeout', async () => {
        jest.useFakeTimers();
        const { promise, socket, callbacks } = connectWithFake({ connectTimeoutMs: 20 });
        let outcome: Error | undefined;
        promise.catch((error: Error) => {
            outcome = error;
        });

        socket.emit('open');
        await jest.advanceTimersByTimeAsync(20);
        socket.emit('message', JSON.stringify(subscribeSuccessResponse));
        await jest.advanceTimersByTimeAsync(0);

        expect(outcome).toBeInstanceOf(StreamSubscribeError);
        expect(callbacks.subscribed).toBe(0);
        expect(socket.terminated).toBe(1);
    });

    it('does not fire onSubscribed when a success frame arrives after an external abort', async () => {
        const controller = new AbortController();
        const { promise, socket, callbacks } = connectWithFake({ signal: controller.signal });

        socket.emit('open');
        controller.abort();
        socket.emit('message', JSON.stringify(subscribeSuccessResponse));

        await expect(promise).rejects.toThrow('stream connect aborted');
        expect(callbacks.subscribed).toBe(0);
        expect(socket.terminated).toBe(1);
    });

    it('closes the socket when the connect attempt is aborted', async () => {
        const controller = new AbortController();
        const { promise, socket } = connectWithFake({ signal: controller.signal });

        socket.emit('open');
        controller.abort();

        await expect(promise).rejects.toThrow('stream connect aborted');
        expect(socket.terminated).toBe(1);
    });

    it('exposes close on the connected stream', async () => {
        const { promise, socket } = connectWithFake();
        const connected = await subscribe(socket, promise);

        connected.close(1000, 'done');

        expect(socket.closed).toEqual([{ code: 1000, reason: 'done' }]);
    });
});
