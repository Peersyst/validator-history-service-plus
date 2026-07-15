// Resource-owning peer probe connection. One class per socket, structured like streams/client.ts:
// injected IO dependencies, bound handlers, budget timers. Owns TLS connect, the XRPL upgrade handshake,
// identity verification, and the post-upgrade TMPing/TMPong loop. Does NOT own reconnection,
// active-set policy, or cadence: the observer supervisor owns those.
import * as tls from 'node:tls';
import { encodeNodePublic } from 'ripple-address-codec';
import type { NodePublicKey } from '@vhs-plus/domain';
import { XrplReasonError } from '../reason-error.ts';
import {
    buildUpgradeRequest,
    computeSessionSignature,
    parseHandshakeResponse,
    type HandshakeKeypair,
} from './handshake.ts';
import { encodePingFrame, encodePongFrame } from './frame.ts';
import { createFrameReader, type FrameReader } from './frame-reader.ts';

/** TCP or TLS connection failed before an accepted handshake. */
export class ProbeConnectError extends Error {
    constructor(message: string) {
        super(message);
        this.name = 'ProbeConnectError';
    }
}

/** The handshake completed with a non-accepted outcome. `reason` carries `peer_full`/`identity_mismatch`/... */
export class ProbeHandshakeError extends XrplReasonError<string> {}

/**
 * One upgraded probe connection. `ping()` sends a fresh `ptPING` and returns the sequence it used so
 * the caller can time the round trip. The echoed sequence arrives via `onPong`. It returns `null` when
 * the connection is already closed. Callbacks are set by the caller immediately after connect resolves.
 */
export interface ConnectedPeerProbe {
    ping(): number | null;
    onPong(cb: (seq: number) => void): void;
    onClose(cb: (info: { readonly code: number | null }) => void): void;
    onError(cb: (err: Error) => void): void;
    close(): void;
}

/** Endpoint-specific inputs for one probe connection attempt. */
export interface XrplPeerProbeConnectArgs {
    readonly ip: string;
    readonly port: number;
    readonly expectedNodeKey: NodePublicKey;
    readonly signal: AbortSignal;
}

/** Minimal TLS socket surface the probe drives. The real impl adapts a `node:tls` `TLSSocket`. */
export interface ProbeTlsSocket {
    getFinished(): Uint8Array | undefined;
    getPeerFinished(): Uint8Array | undefined;
    write(data: Uint8Array): void;
    destroy(): void;
}

/** Event callbacks the TLS connector invokes on the connecting socket. */
export interface TlsConnectArgs {
    readonly host: string;
    readonly port: number;
    readonly onSecureConnect: () => void;
    readonly onData: (chunk: Buffer) => void;
    readonly onError: (err: Error) => void;
    readonly onClose: () => void;
}

/** Injected TLS connection factory for tests. Production pins TLS 1.2 with Web-PKI verification off. */
export type TlsConnectFn = (args: TlsConnectArgs) => ProbeTlsSocket;

/** Narrow node:tls binding consumed by the production probe adapter. */
export type NodeTlsConnectFn = (
    options: tls.ConnectionOptions,
) => Pick<tls.TLSSocket, 'once' | 'on' | 'getFinished' | 'getPeerFinished' | 'write' | 'destroy'>;

/** Stable observer identity, XRPL chain, timeouts, and IO dependencies for every connection from one client. */
export interface XrplPeerProbeClientOptions {
    readonly keypair: HandshakeKeypair;
    readonly networkId: number | null;
    readonly connectTimeoutMs: number;
    readonly handshakeTimeoutMs: number;
    readonly tlsConnectImpl?: TlsConnectFn;
}

/** Explicit outcome of one probe connection and peer-protocol identity handshake. */
export type XrplPeerProbeConnectOutcome =
    | { readonly kind: 'connected'; readonly probe: ConnectedPeerProbe }
    | { readonly kind: 'connect-failed'; readonly error: Error }
    | { readonly kind: 'peer-full'; readonly error: Error }
    | { readonly kind: 'identity-mismatch'; readonly error: Error }
    | { readonly kind: 'handshake-failed'; readonly reason: string; readonly error: Error };

/** Connect to peer endpoints using the client-wide observer identity and XRPL chain configuration. */
export interface XrplPeerProbeClient {
    connect(args: XrplPeerProbeConnectArgs): Promise<XrplPeerProbeConnectOutcome>;
}

/** Build the production probe client. Identity is verified by XRPL key + session signature, not Web PKI. */
export function createXrplPeerProbeClient(opts: XrplPeerProbeClientOptions): XrplPeerProbeClient {
    const tlsConnectImpl = opts.tlsConnectImpl ?? defaultTlsConnect;
    return {
        connect(args: XrplPeerProbeConnectArgs): Promise<XrplPeerProbeConnectOutcome> {
            if (args.signal.aborted) {
                return Promise.resolve({
                    kind: 'connect-failed',
                    error: new ProbeConnectError('probe connect aborted'),
                });
            }
            try {
                return new PeerProbeAttempt(args, opts, tlsConnectImpl).result;
            } catch (error: unknown) {
                return Promise.resolve({ kind: 'connect-failed', error: normalizeProbeConnectError(error) });
            }
        },
    };
}

function normalizeProbeConnectError(error: unknown): ProbeConnectError {
    if (error instanceof ProbeConnectError) return error;
    return new ProbeConnectError(error instanceof Error ? error.message : 'probe connection setup failed');
}

/** The head of a handshake response is bounded so a peer cannot force unbounded buffering. */
const MAX_RESPONSE_HEAD_BYTES = 64 * 1024;

/** Owns one socket from TLS connect through the upgraded ping loop or a terminal failure. */
class PeerProbeAttempt {
    readonly result: Promise<XrplPeerProbeConnectOutcome>;

    private readonly args: XrplPeerProbeConnectArgs;
    private readonly keypair: HandshakeKeypair;
    private readonly networkId: number | null;
    private readonly handshakeTimeoutMs: number;
    private readonly nodePublicKeyBase58: string;
    private readonly socket: ProbeTlsSocket;
    private resolve!: (outcome: XrplPeerProbeConnectOutcome) => void;

    private phase: 'connecting' | 'handshaking' | 'upgraded' = 'connecting';
    private settled = false; // connect promise settled (accepted or failed)
    private terminated = false; // socket torn down and callbacks silenced
    private connectTimer: NodeJS.Timeout | undefined;
    private handshakeTimer: NodeJS.Timeout | undefined;
    private responseBuffer = Buffer.alloc(0);
    private frameReader: FrameReader | undefined;
    private finished: Uint8Array = Buffer.alloc(0);
    private peerFinished: Uint8Array = Buffer.alloc(0);
    private seq = 0;
    private pongCb: (seq: number) => void = () => {};
    private closeCb: (info: { readonly code: number | null }) => void = () => {};
    private errorCb: (err: Error) => void = () => {};

    constructor(args: XrplPeerProbeConnectArgs, opts: XrplPeerProbeClientOptions, connect: TlsConnectFn) {
        this.args = args;
        this.keypair = opts.keypair;
        this.networkId = opts.networkId;
        this.handshakeTimeoutMs = opts.handshakeTimeoutMs;
        this.nodePublicKeyBase58 = encodeNodePublic(Buffer.from(opts.keypair.publicKey, 'hex'));
        this.result = new Promise((resolve) => {
            this.resolve = resolve;
        });
        this.args.signal.addEventListener('abort', this.handleAbort, { once: true });
        try {
            this.socket = connect({
                host: args.ip,
                port: args.port,
                onSecureConnect: this.handleSecureConnect,
                onData: this.handleData,
                onError: this.handleSocketError,
                onClose: this.handleSocketClose,
            });
        } catch (error: unknown) {
            this.args.signal.removeEventListener('abort', this.handleAbort);
            throw error;
        }
        this.connectTimer = setTimeout(this.handleConnectTimeout, opts.connectTimeoutMs);
    }

    private readonly handleAbort = (): void => {
        this.failConnect(new ProbeConnectError('probe connect aborted'));
    };

    private readonly handleConnectTimeout = (): void => {
        this.failConnect(new ProbeConnectError('probe connect timed out'));
    };

    private readonly handleHandshakeTimeout = (): void => {
        this.failHandshake(new ProbeHandshakeError('handshake_timeout', 'probe handshake timed out'));
    };

    private readonly handleSecureConnect = (): void => {
        if (this.settled || this.terminated) {
            return;
        }
        this.clearTimers();
        const finished = this.socket.getFinished();
        const peerFinished = this.socket.getPeerFinished();
        if (
            finished === undefined ||
            finished.length === 0 ||
            peerFinished === undefined ||
            peerFinished.length === 0
        ) {
            this.failConnect(new ProbeConnectError('empty TLS Finished buffers'));
            return;
        }
        this.finished = finished;
        this.peerFinished = peerFinished;
        let signature: string;
        try {
            signature = computeSessionSignature({ finished, peerFinished, keypair: this.keypair });
        } catch (error) {
            this.failConnect(
                new ProbeConnectError(error instanceof Error ? error.message : 'session signature failed'),
            );
            return;
        }
        const request = buildUpgradeRequest({
            nodePublicKeyBase58: this.nodePublicKeyBase58,
            sessionSignature: signature,
            networkId: this.networkId,
        });
        this.phase = 'handshaking';
        this.handshakeTimer = setTimeout(this.handleHandshakeTimeout, this.handshakeTimeoutMs);
        this.socket.write(Buffer.from(request, 'latin1'));
    };

    private readonly handleData = (chunk: Buffer): void => {
        if (this.terminated) {
            return;
        }
        if (this.phase === 'handshaking') {
            this.responseBuffer = Buffer.concat([this.responseBuffer, chunk]);
            this.consumeHandshakeResponse();
            return;
        }
        if (this.phase === 'upgraded') {
            // Stream-drain: the reader skips large peer frames without buffering and surfaces pongs
            // immediately. It never awaits Postgres, so this data handler stays cheap and non-blocking.
            this.frameReader?.push(chunk);
        }
    };

    private consumeHandshakeResponse(): void {
        const separator = this.responseBuffer.indexOf('\r\n\r\n');
        if (separator === -1) {
            if (this.responseBuffer.length > MAX_RESPONSE_HEAD_BYTES) {
                this.failHandshake(new ProbeHandshakeError('malformed_response', 'handshake response head too large'));
            }
            return;
        }
        const head = this.responseBuffer.subarray(0, separator).toString('latin1');
        const rest = this.responseBuffer.subarray(separator + 4);
        const outcome = parseHandshakeResponse({
            responseHead: head,
            expectedKey: this.args.expectedNodeKey,
            finished: this.finished,
            peerFinished: this.peerFinished,
        });
        if (outcome.kind === 'accepted') {
            this.clearTimers();
            this.settled = true;
            this.phase = 'upgraded';
            this.frameReader = createFrameReader({
                // rippled disconnects an unanswered ping after ~60s, so reply with the same seq.
                onPing: (seq) => this.socket.write(encodePongFrame(seq)),
                onPong: (seq) => this.pongCb(seq),
                onError: (err) => this.handleProtocolError(err),
            });
            this.args.signal.removeEventListener('abort', this.handleAbort);
            this.resolve({ kind: 'connected', probe: this.connectedProbe() });
            // Frame bytes that trailed the response head are the start of the post-upgrade stream.
            // Defer the push with queueMicrotask so the awaiting connect() continuation runs first:
            // resolve() above enqueues that continuation's microtask, and FIFO microtask ordering
            // guarantees it installs onPong/onClose/onError before this deferred push can reach them.
            // Guard on `terminated` so a caller that closes (or a socket that fails) before this runs
            // does not process stale bytes or fire a callback twice.
            if (rest.length > 0) {
                const frameReader = this.frameReader;
                queueMicrotask(() => {
                    if (this.terminated) {
                        return;
                    }
                    frameReader.push(Buffer.from(rest));
                });
            }
            return;
        }
        if (outcome.kind === 'peer-full') {
            this.failHandshake(new ProbeHandshakeError('peer_full', 'peer is full'));
            return;
        }
        this.failHandshake(new ProbeHandshakeError(outcome.reason, `handshake rejected: ${outcome.reason}`));
    }

    private handleProtocolError(err: Error): void {
        if (this.terminated) {
            return;
        }
        this.terminated = true;
        this.clearTimers();
        this.socket.destroy();
        this.errorCb(err);
    }

    private readonly handleSocketError = (err: Error): void => {
        if (this.terminated) {
            return;
        }
        if (!this.settled) {
            this.failConnect(new ProbeConnectError(err.message));
            return;
        }
        this.terminated = true;
        this.clearTimers();
        this.errorCb(err);
    };

    private readonly handleSocketClose = (): void => {
        if (this.terminated) {
            return;
        }
        if (!this.settled) {
            this.failConnect(new ProbeConnectError('socket closed before handshake completed'));
            return;
        }
        this.terminated = true;
        this.clearTimers();
        this.closeCb({ code: null });
    };

    private connectedProbe(): ConnectedPeerProbe {
        return {
            ping: (): number | null => {
                if (this.terminated) {
                    return null;
                }
                const seq = this.seq;
                this.seq += 1;
                this.socket.write(encodePingFrame(seq));
                return seq;
            },
            onPong: (cb): void => {
                this.pongCb = cb;
            },
            onClose: (cb): void => {
                this.closeCb = cb;
            },
            onError: (cb): void => {
                this.errorCb = cb;
            },
            close: (): void => {
                this.closeByCaller();
            },
        };
    }

    private closeByCaller(): void {
        if (this.terminated) {
            return;
        }
        this.terminated = true;
        this.clearTimers();
        this.socket.destroy();
    }

    private failConnect(error: ProbeConnectError): void {
        if (this.settled || this.terminated) {
            return;
        }
        this.settle();
        this.resolve({ kind: 'connect-failed', error });
    }

    private failHandshake(error: ProbeHandshakeError): void {
        if (this.settled || this.terminated) {
            return;
        }
        this.settle();
        if (error.reason === 'peer_full') {
            this.resolve({ kind: 'peer-full', error });
            return;
        }
        if (error.reason === 'identity_mismatch') {
            this.resolve({ kind: 'identity-mismatch', error });
            return;
        }
        this.resolve({ kind: 'handshake-failed', reason: error.reason, error });
    }

    private settle(): void {
        this.settled = true;
        this.terminated = true;
        this.clearTimers();
        this.args.signal.removeEventListener('abort', this.handleAbort);
        this.socket.destroy();
    }

    private clearTimers(): void {
        if (this.connectTimer !== undefined) {
            clearTimeout(this.connectTimer);
            this.connectTimer = undefined;
        }
        if (this.handshakeTimer !== undefined) {
            clearTimeout(this.handshakeTimer);
            this.handshakeTimer = undefined;
        }
    }
}

const nodeTlsConnect: NodeTlsConnectFn = (options) => tls.connect(options);

/** Production TLS connector: pin TLS 1.2 so finished messages are reliable, and skip Web PKI. */
export function defaultTlsConnect(args: TlsConnectArgs, connect: NodeTlsConnectFn = nodeTlsConnect): ProbeTlsSocket {
    const socket = connect({
        host: args.host,
        port: args.port,
        minVersion: 'TLSv1.2',
        maxVersion: 'TLSv1.2',
        rejectUnauthorized: false,
    });
    socket.once('secureConnect', args.onSecureConnect);
    socket.on('data', args.onData);
    socket.on('error', args.onError);
    socket.on('close', args.onClose);
    return {
        getFinished: () => socket.getFinished(),
        getPeerFinished: () => socket.getPeerFinished(),
        write: (data) => {
            socket.write(Buffer.from(data));
        },
        destroy: () => {
            socket.destroy();
        },
    };
}
