import { describe, expect, it, jest } from '@jest/globals';
import { parseNodePublicKey, Result, type NodePublicKey } from '@vhs-plus/domain';
import {
    createXrplPeerProbeClient,
    defaultTlsConnect,
    ProbeConnectError,
    type ConnectedPeerProbe,
    type NodeTlsConnectFn,
    type ProbeTlsSocket,
    type TlsConnectArgs,
    type XrplPeerProbeConnectArgs,
    type XrplPeerProbeConnectOutcome,
} from '../../src/probe/client.ts';
import { computeSessionSignature } from '../../src/probe/handshake.ts';
import { generateProbeKeypair } from '../../src/probe/keypair.ts';
import { encodePingFrame, encodePongFrame } from '../../src/probe/frame.ts';

const finished = Buffer.from(Array.from({ length: 16 }, (_, i) => i + 1));
const peerFinished = Buffer.from(Array.from({ length: 16 }, (_, i) => 16 - i));

function nodeKey(value: string): NodePublicKey {
    const result = parseNodePublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function connectedProbe(outcome: XrplPeerProbeConnectOutcome): ConnectedPeerProbe {
    if (outcome.kind !== 'connected') {
        throw outcome.error;
    }
    return outcome.probe;
}

function pingSequence(probe: ConnectedPeerProbe): number {
    const seq = probe.ping();
    if (seq === null) {
        throw new Error('expected an open probe connection');
    }
    return seq;
}

/** A scriptable TLS socket that captures writes and lets a test drive the connection callbacks. */
class FakeTlsSocket implements ProbeTlsSocket {
    readonly writes: Buffer[] = [];
    destroyCount = 0;

    get destroyed(): boolean {
        return this.destroyCount > 0;
    }

    constructor(private readonly callbacks: TlsConnectArgs) {}

    getFinished(): Buffer | undefined {
        return finished;
    }
    getPeerFinished(): Buffer | undefined {
        return peerFinished;
    }
    write(data: Uint8Array): void {
        this.writes.push(Buffer.from(data));
    }
    destroy(): void {
        this.destroyCount += 1;
    }

    secureConnect(): void {
        this.callbacks.onSecureConnect();
    }
    receive(data: Buffer): void {
        this.callbacks.onData(data);
    }
    error(err: Error): void {
        this.callbacks.onError(err);
    }
    closeSocket(): void {
        this.callbacks.onClose();
    }
}

class RecordingNodeTlsSocket {
    readonly writes: Buffer[] = [];
    destroyCount = 0;
    secureConnectListener: (() => void) | undefined;
    dataListener: ((chunk: Buffer) => void) | undefined;
    errorListener: ((error: Error) => void) | undefined;
    closeListener: (() => void) | undefined;

    once(event: string, listener: (...args: unknown[]) => void): this {
        if (event === 'secureConnect') {
            this.secureConnectListener = () => listener();
        }
        return this;
    }

    on(event: string, listener: (...args: unknown[]) => void): this {
        if (event === 'data') {
            this.dataListener = (chunk) => listener(chunk);
        } else if (event === 'error') {
            this.errorListener = (error) => listener(error);
        } else if (event === 'close') {
            this.closeListener = () => listener();
        }
        return this;
    }

    getFinished(): Buffer {
        return finished;
    }

    getPeerFinished(): Buffer {
        return peerFinished;
    }

    write(data: Buffer): void {
        this.writes.push(data);
    }

    destroy(): void {
        this.destroyCount += 1;
    }
}

interface Harness {
    connect: () => Promise<XrplPeerProbeConnectOutcome>;
    abort: () => void;
    socketRef: { socket?: FakeTlsSocket };
    accepted101: Buffer;
    // Bytes after the response head are the start of the post-upgrade frame stream.
    responseWith: (statusLine: string, headers: Record<string, string>, trailer?: Buffer) => Buffer;
    // An accepted 101 response with post-upgrade frame bytes trailing the header block in the same
    // synchronous chunk, the way a real peer can pack the frame start behind the TCP segment carrying
    // the handshake response.
    acceptedResponseWithTrailer: (trailer: Buffer) => Buffer;
}

function harness(
    opts: {
        connectTimeoutMs?: number;
        handshakeTimeoutMs?: number;
        tlsConnectImpl?: (args: TlsConnectArgs) => ProbeTlsSocket;
    } = {},
): Harness {
    const socketRef: { socket?: FakeTlsSocket } = {};
    const own = generateProbeKeypair();
    const client = createXrplPeerProbeClient({
        keypair: own.keypair,
        networkId: 0,
        connectTimeoutMs: opts.connectTimeoutMs ?? 1000,
        handshakeTimeoutMs: opts.handshakeTimeoutMs ?? 1000,
        tlsConnectImpl:
            opts.tlsConnectImpl ??
            ((tlsArgs: TlsConnectArgs): ProbeTlsSocket => {
                const socket = new FakeTlsSocket(tlsArgs);
                socketRef.socket = socket;
                return socket;
            }),
    });

    const peer = generateProbeKeypair();
    const peerSignature = computeSessionSignature({ finished, peerFinished, keypair: peer.keypair });
    const abortController = new AbortController();
    const args: XrplPeerProbeConnectArgs = {
        ip: '203.0.113.7',
        port: 51235,
        expectedNodeKey: nodeKey(peer.nodePublicKeyBase58),
        signal: abortController.signal,
    };

    const responseWith = (statusLine: string, headers: Record<string, string>, trailer?: Buffer): Buffer => {
        const lines = [statusLine, ...Object.entries(headers).map(([name, value]) => `${name}: ${value}`)];
        const head = Buffer.from(`${lines.join('\r\n')}\r\n\r\n`, 'latin1');
        return trailer ? Buffer.concat([head, trailer]) : head;
    };

    const accepted101 = responseWith('HTTP/1.1 101 Switching Protocols', {
        'Public-Key': peer.nodePublicKeyBase58,
        'Session-Signature': peerSignature,
    });

    const acceptedResponseWithTrailer = (trailer: Buffer): Buffer =>
        responseWith(
            'HTTP/1.1 101 Switching Protocols',
            {
                'Public-Key': peer.nodePublicKeyBase58,
                'Session-Signature': peerSignature,
            },
            trailer,
        );

    return {
        connect: () => client.connect(args),
        abort: () => abortController.abort(),
        socketRef,
        accepted101,
        responseWith,
        acceptedResponseWithTrailer,
    };
}

/** Build a 6-byte peer-frame header for a message type and payload length. */
function frameHeader(messageType: number, payloadLength: number): Buffer {
    const header = Buffer.alloc(6);
    header.writeUInt32BE(payloadLength, 0);
    header.writeUInt16BE(messageType, 4);
    return header;
}

// A compressed-frame header (top bit set): a terminal protocol error the frame reader rejects as
// soon as it is processed. Used to simulate a peer that packs a bad frame directly behind the
// upgrade response head, in the same TCP segment / synchronous `receive` call.
const malformedTrailer = Buffer.from([0x80, 0x00, 0x00, 0x04, 0x00, 0x03, 0x08, 0x00, 0x10, 0x00]);

describe('defaultTlsConnect', () => {
    it('pins TLS 1.2 and adapts the node socket contract', () => {
        const rawSocket = new RecordingNodeTlsSocket();
        let connectOptions: Parameters<NodeTlsConnectFn>[0] | undefined;
        const events: string[] = [];
        const received: Buffer[] = [];
        const errors: Error[] = [];
        const terminalError = new Error('socket failed');
        const connect: NodeTlsConnectFn = (options) => {
            connectOptions = options;
            // SAFETY: the recording socket implements every method the adapter's Pick<TLSSocket> consumes.
            return rawSocket as unknown as ReturnType<NodeTlsConnectFn>;
        };

        const socket = defaultTlsConnect(
            {
                host: '203.0.113.7',
                port: 51235,
                onSecureConnect: () => events.push('secureConnect'),
                onData: (chunk) => {
                    events.push('data');
                    received.push(chunk);
                },
                onError: (error) => {
                    events.push('error');
                    errors.push(error);
                },
                onClose: () => events.push('close'),
            },
            connect,
        );

        expect(connectOptions).toEqual({
            host: '203.0.113.7',
            port: 51235,
            minVersion: 'TLSv1.2',
            maxVersion: 'TLSv1.2',
            rejectUnauthorized: false,
        });
        const chunk = Buffer.from('peer data');
        rawSocket.secureConnectListener?.();
        rawSocket.dataListener?.(chunk);
        rawSocket.errorListener?.(terminalError);
        rawSocket.closeListener?.();
        expect(events).toEqual(['secureConnect', 'data', 'error', 'close']);
        expect(received).toEqual([chunk]);
        expect(errors).toEqual([terminalError]);

        expect(socket.getFinished()).toBe(finished);
        expect(socket.getPeerFinished()).toBe(peerFinished);
        socket.write(new Uint8Array([1, 2, 3]));
        expect(rawSocket.writes).toEqual([Buffer.from([1, 2, 3])]);
        expect(Buffer.isBuffer(rawSocket.writes[0])).toBe(true);
        socket.destroy();
        expect(rawSocket.destroyCount).toBe(1);
    });
});

describe('createXrplPeerProbeClient', () => {
    it('resolves ConnectedPeerProbe on a scripted 101 and pings/pongs', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        // The upgrade request was written after TLS secured.
        expect(socket.writes).toHaveLength(1);
        socket.receive(h.accepted101);
        const probe = connectedProbe(await promise);

        const pongs: number[] = [];
        probe.onPong((seq) => pongs.push(seq));
        const seq = pingSequence(probe);
        expect(socket.writes.at(-1)).toEqual(encodePingFrame(seq));

        socket.receive(encodePongFrame(seq));
        expect(pongs).toEqual([seq]);
    });

    it('answers an inbound ptPING with a ptPONG of the same seq', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        socket.receive(h.accepted101);
        connectedProbe(await promise);

        socket.receive(encodePingFrame(9));
        expect(socket.writes.at(-1)).toEqual(encodePongFrame(9));
    });

    it('decodes a pong and answers an inbound ptPING that trail a huge skipped non-ping frame', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        socket.receive(h.accepted101);
        const probe = connectedProbe(await promise);

        const pongs: number[] = [];
        probe.onPong((seq) => pongs.push(seq));
        const seq = pingSequence(probe);
        const writesAfterPing = socket.writes.length;

        // A rippled peer's large post-upgrade frame arrives first, split across chunks, then the pong for
        // our ping and an inbound ptPING. The old whole-frame buffering held these behind the big frame
        // (and burned the event loop copying it); the streaming reader must surface both immediately.
        const bigLen = 5 * 1024 * 1024;
        socket.receive(frameHeader(2, bigLen));
        const filler = Buffer.alloc(64 * 1024);
        for (let sent = 0; sent < bigLen; sent += filler.length) {
            const take = Math.min(filler.length, bigLen - sent);
            socket.receive(take === filler.length ? filler : filler.subarray(0, take));
        }
        socket.receive(encodePongFrame(seq));
        socket.receive(encodePingFrame(3));

        expect(pongs).toEqual([seq]);
        // The only write after our ping is the ptPONG reply to the inbound ptPING, nothing buffered or lost.
        expect(socket.writes.at(-1)).toEqual(encodePongFrame(3));
        expect(socket.writes.length).toBe(writesAfterPing + 1);
    });

    it('tears down the socket and reports onError on a compressed post-upgrade frame', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        socket.receive(h.accepted101);
        const probe = connectedProbe(await promise);

        let error: Error | undefined;
        probe.onError((err) => {
            error = err;
        });
        socket.receive(Buffer.from([0x80, 0x00, 0x00, 0x04, 0x00, 0x03, 0x08, 0x00, 0x10, 0x00]));
        expect(error).toBeInstanceOf(Error);
        expect(socket.destroyed).toBe(true);
    });

    it('returns a failure and destroys the socket when aborted during TLS connect', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;

        h.abort();

        await expect(promise).resolves.toMatchObject({
            kind: 'connect-failed',
            error: { name: 'ProbeConnectError', message: 'probe connect aborted' },
        });
        expect(socket.destroyCount).toBe(1);
    });

    it('returns a failure and destroys the socket when aborted during the handshake', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();

        h.abort();

        await expect(promise).resolves.toMatchObject({
            kind: 'connect-failed',
            error: { name: 'ProbeConnectError', message: 'probe connect aborted' },
        });
        expect(socket.destroyCount).toBe(1);
    });

    it('returns a failure and destroys the socket on connect timeout', async () => {
        jest.useFakeTimers();
        try {
            const h = harness({ connectTimeoutMs: 5 });
            const promise = h.connect();
            const socket = h.socketRef.socket!;

            jest.advanceTimersByTime(5);

            await expect(promise).resolves.toMatchObject({
                kind: 'connect-failed',
                error: { name: 'ProbeConnectError', message: 'probe connect timed out' },
            });
            expect(socket.destroyCount).toBe(1);
        } finally {
            jest.useRealTimers();
        }
    });

    it('returns a failure and destroys the socket on handshake timeout', async () => {
        jest.useFakeTimers();
        try {
            const h = harness({ handshakeTimeoutMs: 25 });
            const promise = h.connect();
            const socket = h.socketRef.socket!;
            socket.secureConnect();

            jest.advanceTimersByTime(25);

            await expect(promise).resolves.toMatchObject({
                kind: 'handshake-failed',
                reason: 'handshake_timeout',
                error: { name: 'ProbeHandshakeError', message: 'probe handshake timed out' },
            });
            expect(socket.destroyCount).toBe(1);
        } finally {
            jest.useRealTimers();
        }
    });

    it('returns a failure and destroys the socket when it errors before the handshake', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;

        socket.error(new Error('TLS connection failed'));

        await expect(promise).resolves.toMatchObject({
            kind: 'connect-failed',
            error: { name: 'ProbeConnectError', message: 'TLS connection failed' },
        });
        expect(socket.destroyCount).toBe(1);
    });

    it('returns a failure and destroys the socket when it closes during the handshake', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();

        socket.closeSocket();

        await expect(promise).resolves.toMatchObject({
            kind: 'connect-failed',
            error: { name: 'ProbeConnectError', message: 'socket closed before handshake completed' },
        });
        expect(socket.destroyCount).toBe(1);
    });

    it('returns peer-full on a non-101 response', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        socket.receive(h.responseWith('HTTP/1.1 503 Service Unavailable', { 'Peer-IPs': '1.2.3.4:51235' }));
        await expect(promise).resolves.toMatchObject({
            kind: 'peer-full',
            error: { name: 'ProbeHandshakeError', reason: 'peer_full' },
        });
    });

    it('returns identity-mismatch on a 101 with the wrong key', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        const wrongKey = generateProbeKeypair().nodePublicKeyBase58;
        socket.receive(
            h.responseWith('HTTP/1.1 101 Switching Protocols', {
                'Public-Key': wrongKey,
                'Session-Signature': 'AAAA',
            }),
        );
        await expect(promise).resolves.toMatchObject({
            kind: 'identity-mismatch',
            error: { name: 'ProbeHandshakeError', reason: 'identity_mismatch' },
        });
    });

    it('allows a delimiter-free response head up to 64 KiB and rejects the next byte', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();

        socket.receive(Buffer.alloc(16 * 1024, 'a'));
        socket.receive(Buffer.alloc(48 * 1024, 'b'));
        expect(socket.destroyCount).toBe(0);

        socket.receive(Buffer.from('c'));

        await expect(promise).resolves.toMatchObject({
            kind: 'handshake-failed',
            reason: 'malformed_response',
            error: { name: 'ProbeHandshakeError', message: 'handshake response head too large' },
        });
        expect(socket.destroyCount).toBe(1);
    });

    it('returns connect-failed when TLS setup throws synchronously', async () => {
        const h = harness({
            tlsConnectImpl: () => {
                throw new Error('TLS setup failed');
            },
        });

        await expect(h.connect()).resolves.toMatchObject({
            kind: 'connect-failed',
            error: { name: 'ProbeConnectError', message: 'TLS setup failed' },
        });
    });

    it('returns connect-failed when TLS Finished buffers are empty', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        // Override getFinished to simulate an empty Finished buffer (the existential TLS-1.3 risk).
        socket.getFinished = () => Buffer.alloc(0);
        socket.secureConnect();
        await expect(promise).resolves.toMatchObject({ kind: 'connect-failed', error: expect.any(ProbeConnectError) });
    });

    it('close() tears down the socket', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        socket.receive(h.accepted101);
        const probe = connectedProbe(await promise);

        probe.close();
        expect(socket.destroyed).toBe(true);
        expect(probe.ping()).toBeNull();
    });

    it('forwards an organic socket close after upgrade to onClose', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        socket.receive(h.accepted101);
        const probe = connectedProbe(await promise);

        let closed = false;
        probe.onClose(() => {
            closed = true;
        });
        socket.closeSocket();
        expect(closed).toBe(true);
    });

    it('forwards a socket error after upgrade to onError exactly once', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        socket.receive(h.accepted101);
        const probe = connectedProbe(await promise);

        const errors: Error[] = [];
        probe.onError((error) => errors.push(error));
        const terminalError = new Error('socket failed');

        socket.error(terminalError);
        socket.error(new Error('duplicate error'));
        socket.closeSocket();

        expect(errors).toEqual([terminalError]);
        expect(probe.ping()).toBeNull();
    });

    it('installs the error callback before trailing bytes packed behind the 101 can fire a terminal error', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;

        // Mirrors real caller shape: `await client.connect(args)` attaches its continuation to the
        // promise immediately, before any (real, async) socket data arrives. Using `.then` here lets
        // the test drive the rest of the handshake synchronously while still registering the
        // continuation before `resolve()` runs, matching production ordering.
        const order: string[] = [];
        let capturedError: Error | undefined;
        const ready = promise.then((outcome) => {
            const probe = connectedProbe(outcome);
            order.push('handlers-installed');
            probe.onError((err) => {
                order.push('error-fired');
                capturedError = err;
            });
        });

        socket.secureConnect();
        socket.receive(h.acceptedResponseWithTrailer(malformedTrailer));

        // resolve() ran synchronously inside `receive`, but no microtask has had a chance to run yet,
        // so neither the continuation nor the deferred trailing-byte push has executed.
        expect(order).toEqual([]);

        await ready;

        expect(order).toEqual(['handlers-installed', 'error-fired']);
        expect(capturedError).toBeInstanceOf(Error);
        expect(socket.destroyed).toBe(true);
    });

    it('does not process trailing bytes or double-notify when the caller closes before the deferred push runs', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;

        let errorCount = 0;
        let closeCount = 0;
        const ready = promise.then((outcome) => {
            const probe = connectedProbe(outcome);
            probe.onError(() => {
                errorCount += 1;
            });
            probe.onClose(() => {
                closeCount += 1;
            });
            // The caller tears the probe down synchronously, in the same continuation that installed
            // the handlers, before the deferred trailing-byte push (queued behind this continuation)
            // gets a turn.
            probe.close();
        });

        socket.secureConnect();
        socket.receive(h.acceptedResponseWithTrailer(malformedTrailer));

        await ready;
        // Flush any further queued microtasks so a missed `terminated` guard would have surfaced by now.
        await Promise.resolve();
        await Promise.resolve();

        expect(errorCount).toBe(0);
        expect(closeCount).toBe(0);
        expect(socket.destroyed).toBe(true);
    });

    it('does not process a stale trailing pong once the caller closes before the deferred push runs', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;

        let pongCount = 0;
        const ready = promise.then((outcome) => {
            const probe = connectedProbe(outcome);
            probe.onPong(() => {
                pongCount += 1;
            });
            probe.close();
        });

        socket.secureConnect();
        socket.receive(h.acceptedResponseWithTrailer(encodePongFrame(7)));

        await ready;
        await Promise.resolve();

        expect(pongCount).toBe(0);
        expect(socket.destroyed).toBe(true);
    });
});
