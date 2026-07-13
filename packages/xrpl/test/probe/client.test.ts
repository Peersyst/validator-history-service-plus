import { describe, expect, it } from '@jest/globals';
import { parseNodePublicKey, Result, type NodePublicKey } from '@vhs-plus/domain';
import {
    createXrplPeerProbeClient,
    ProbeConnectError,
    type ConnectedPeerProbe,
    type ProbeTlsSocket,
    type TlsConnectArgs,
    type XrplPeerProbeConnectArgs,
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

/** A scriptable TLS socket that captures writes and lets a test drive the connection callbacks. */
class FakeTlsSocket implements ProbeTlsSocket {
    readonly writes: Buffer[] = [];
    destroyed = false;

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
        this.destroyed = true;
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

interface Harness {
    connect: () => Promise<ConnectedPeerProbe>;
    args: XrplPeerProbeConnectArgs;
    socketRef: { socket?: FakeTlsSocket };
    accepted101: Buffer;
    // Bytes after the response head are the start of the post-upgrade frame stream.
    responseWith: (statusLine: string, headers: Record<string, string>, trailer?: Buffer) => Buffer;
    // An accepted 101 response with post-upgrade frame bytes trailing the header block in the same
    // synchronous chunk, the way a real peer can pack the frame start behind the TCP segment carrying
    // the handshake response.
    acceptedResponseWithTrailer: (trailer: Buffer) => Buffer;
}

function harness(opts: { connectTimeoutMs?: number; handshakeTimeoutMs?: number } = {}): Harness {
    const socketRef: { socket?: FakeTlsSocket } = {};
    const client = createXrplPeerProbeClient({
        connectTimeoutMs: opts.connectTimeoutMs ?? 1000,
        handshakeTimeoutMs: opts.handshakeTimeoutMs ?? 1000,
        tlsConnectImpl: (tlsArgs: TlsConnectArgs): ProbeTlsSocket => {
            const socket = new FakeTlsSocket(tlsArgs);
            socketRef.socket = socket;
            return socket;
        },
    });

    const peer = generateProbeKeypair();
    const peerSignature = computeSessionSignature({ finished, peerFinished, keypair: peer.keypair });
    const own = generateProbeKeypair();
    const args: XrplPeerProbeConnectArgs = {
        ip: '203.0.113.7',
        port: 51235,
        expectedNodeKey: nodeKey(peer.nodePublicKeyBase58),
        keypair: own.keypair,
        networkId: 0,
        signal: new AbortController().signal,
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
        args,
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

describe('createXrplPeerProbeClient', () => {
    it('resolves ConnectedPeerProbe on a scripted 101 and pings/pongs', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        // The upgrade request was written after TLS secured.
        expect(socket.writes).toHaveLength(1);
        socket.receive(h.accepted101);
        const probe = await promise;

        const pongs: number[] = [];
        probe.onPong((seq) => pongs.push(seq));
        const seq = probe.ping();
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
        await promise;

        socket.receive(encodePingFrame(9));
        expect(socket.writes.at(-1)).toEqual(encodePongFrame(9));
    });

    it('decodes a pong and answers an inbound ptPING that trail a huge skipped non-ping frame', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        socket.receive(h.accepted101);
        const probe = await promise;

        const pongs: number[] = [];
        probe.onPong((seq) => pongs.push(seq));
        const seq = probe.ping();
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
        const probe = await promise;

        let error: Error | undefined;
        probe.onError((err) => {
            error = err;
        });
        socket.receive(Buffer.from([0x80, 0x00, 0x00, 0x04, 0x00, 0x03, 0x08, 0x00, 0x10, 0x00]));
        expect(error).toBeInstanceOf(Error);
        expect(socket.destroyed).toBe(true);
    });

    it('rejects ProbeConnectError on connect timeout', async () => {
        const h = harness({ connectTimeoutMs: 5 });
        const promise = h.connect();
        // Never drive secureConnect: the connect budget expires.
        await expect(promise).rejects.toBeInstanceOf(ProbeConnectError);
    });

    it('rejects ProbeHandshakeError carrying the reason on a non-101 response', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        socket.receive(h.responseWith('HTTP/1.1 503 Service Unavailable', { 'Peer-IPs': '1.2.3.4:51235' }));
        await expect(promise).rejects.toMatchObject({ name: 'ProbeHandshakeError', reason: 'peer_full' });
    });

    it('rejects ProbeHandshakeError identity_mismatch on a 101 with the wrong key', async () => {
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
        await expect(promise).rejects.toMatchObject({ name: 'ProbeHandshakeError', reason: 'identity_mismatch' });
    });

    it('rejects ProbeConnectError when TLS Finished buffers are empty', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        // Override getFinished to simulate an empty Finished buffer (the existential TLS-1.3 risk).
        socket.getFinished = () => Buffer.alloc(0);
        socket.secureConnect();
        await expect(promise).rejects.toBeInstanceOf(ProbeConnectError);
    });

    it('close() tears down the socket', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        socket.receive(h.accepted101);
        const probe = await promise;

        probe.close();
        expect(socket.destroyed).toBe(true);
    });

    it('forwards an organic socket close after upgrade to onClose', async () => {
        const h = harness();
        const promise = h.connect();
        const socket = h.socketRef.socket!;
        socket.secureConnect();
        socket.receive(h.accepted101);
        const probe = await promise;

        let closed = false;
        probe.onClose(() => {
            closed = true;
        });
        socket.closeSocket();
        expect(closed).toBe(true);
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
        const ready = promise.then((probe) => {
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
        const ready = promise.then((probe) => {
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
        const ready = promise.then((probe) => {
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
