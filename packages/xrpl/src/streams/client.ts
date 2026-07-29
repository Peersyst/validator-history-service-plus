import WebSocket from 'ws';
import type { NodePublicKey } from '@vhs-plus/domain';
import { streamNetworkMismatchOf } from './messages.ts';
import {
    buildServerInfoMessage,
    parseServerInfoResponse,
    SERVER_INFO_ID,
    StreamIdentityError,
    type StreamIdentityFailureReason,
} from './server-info.ts';
import { buildSubscribeMessage, isSubscribeRejection, isSubscribeSuccess, SUBSCRIBE_ID } from './subscribe.ts';

/** Options for building a stream client. Tests can inject `WebSocketImpl`. */
export interface XrplStreamClientOptions {
    readonly connectTimeoutMs: number;
    readonly WebSocketImpl?: typeof WebSocket;
}

/** The socket connected but the subscribe command did not complete: the endpoint is reachable. */
export class StreamSubscribeError extends Error {
    readonly _tag = 'StreamSubscribeError' as const;

    constructor(readonly reason: 'timeout' | 'rejected') {
        super(reason === 'timeout' ? 'subscribe timed out' : 'subscribe rejected');
    }
}

/** The endpoint reported the expected node identity on a different XRPL network. */
export class StreamNetworkMismatchError extends Error {
    readonly _tag = 'StreamNetworkMismatchError' as const;

    constructor(
        readonly expectedNetworkId: number,
        readonly actualNetworkId: number,
    ) {
        super(`server_info network id ${actualNetworkId} does not match expected ${expectedNetworkId}`);
        this.name = 'StreamNetworkMismatchError';
    }
}

/** One subscribed socket. Closing is fire-and-forget. Outcomes arrive through the connect callbacks. */
export interface ConnectedXrplStream {
    readonly url: string;
    close(code?: number, reason?: string): void;
}

/** Explicit outcome of one stream connection, identity check, and subscription attempt. */
export type XrplStreamConnectOutcome =
    | { readonly kind: 'connected'; readonly stream: ConnectedXrplStream }
    | { readonly kind: 'connect-failed'; readonly error: Error }
    | { readonly kind: 'identity-failed'; readonly reason: StreamIdentityFailureReason; readonly error: Error }
    | {
          readonly kind: 'network-mismatch';
          readonly expectedNetworkId: number;
          readonly actualNetworkId: number;
          readonly error: StreamNetworkMismatchError;
      }
    | { readonly kind: 'subscribe-failed'; readonly reason: StreamSubscribeError['reason']; readonly error: Error };

/** Inputs and lifecycle callbacks for one expected-node stream connection attempt. */
export interface XrplStreamConnectArgs {
    readonly url: string;
    readonly expectedNodeKey: NodePublicKey;
    readonly expectedNetworkId: number | null;
    readonly signal: AbortSignal;
    readonly onMessage: (json: unknown) => void;
    readonly onClose: (event: { readonly code: number; readonly reason: string }) => void;
    readonly onError: (error: Error) => void;
}

/**
 * One socket, one identity check, one subscription. `connect` returns a connected outcome only after the endpoint
 * reports the expected crawl key and acknowledges subscribe. The app supervisor owns reconnect policy.
 */
export interface XrplStreamClient {
    connect(args: XrplStreamConnectArgs): Promise<XrplStreamConnectOutcome>;
}

/** Build the production stream client over `ws`, with the VHS-proven handshake timeout behavior. */
export function createXrplStreamClient(opts: XrplStreamClientOptions): XrplStreamClient {
    const WebSocketImpl = opts.WebSocketImpl ?? WebSocket;
    return {
        connect(args: XrplStreamConnectArgs): Promise<XrplStreamConnectOutcome> {
            if (args.signal.aborted) {
                return Promise.resolve({ kind: 'connect-failed', error: new Error('stream connect aborted') });
            }
            try {
                return new StreamConnectAttempt(args, opts.connectTimeoutMs, WebSocketImpl).result.then(
                    (stream) => ({ kind: 'connected', stream }),
                    (error: unknown) => toConnectFailure(error),
                );
            } catch (error: unknown) {
                return Promise.resolve(toConnectFailure(error));
            }
        },
    };
}

function toConnectFailure(error: unknown): Exclude<XrplStreamConnectOutcome, { readonly kind: 'connected' }> {
    if (error instanceof StreamIdentityError) {
        return { kind: 'identity-failed', reason: error.reason, error };
    }
    if (error instanceof StreamNetworkMismatchError) {
        return {
            kind: 'network-mismatch',
            expectedNetworkId: error.expectedNetworkId,
            actualNetworkId: error.actualNetworkId,
            error,
        };
    }
    if (error instanceof StreamSubscribeError) {
        return { kind: 'subscribe-failed', reason: error.reason, error };
    }
    return { kind: 'connect-failed', error: error instanceof Error ? error : new Error(String(error)) };
}

/** Owns the mutable state for one socket from construction through verified subscribe acknowledgement. */
class StreamConnectAttempt {
    readonly result: Promise<ConnectedXrplStream>;

    private readonly args: XrplStreamConnectArgs;
    private readonly ws: WebSocket;
    private readonly resolve: (stream: ConnectedXrplStream) => void;
    private readonly reject: (error: Error) => void;
    private opened = false;
    private identityVerified = false;
    private subscribed = false;
    private messageCallbacksEnabled = false;
    private settled = false;
    // One shared deadline for the whole connect. Armed at construction so handshake, identity, and
    // subscribe spend one budget: total settlement never exceeds connectTimeoutMs.
    private budgetTimer: NodeJS.Timeout | undefined;

    constructor(args: XrplStreamConnectArgs, connectTimeoutMs: number, WebSocketImpl: typeof WebSocket) {
        this.args = args;
        let resolveResult: ((stream: ConnectedXrplStream) => void) | undefined;
        let rejectResult: ((error: Error) => void) | undefined;
        this.result = new Promise((res, rej) => {
            resolveResult = res;
            rejectResult = rej;
        });
        if (resolveResult === undefined || rejectResult === undefined) {
            throw new Error('stream connection promise did not initialize synchronously');
        }
        this.resolve = resolveResult;
        this.reject = rejectResult;
        // At construction the remaining budget is the full timeout. Handshake, identity, and subscribe
        // all spend this one original budget rather than arming a new phase timeout.
        this.ws = new WebSocketImpl(args.url, { handshakeTimeout: connectTimeoutMs });
        this.args.signal.addEventListener('abort', this.handleAbort, { once: true });
        this.ws.on('open', this.handleOpen);
        this.ws.on('message', this.handleMessage);
        this.ws.on('close', this.handleClose);
        this.ws.on('error', this.handleError);
        this.budgetTimer = setTimeout(this.handleBudgetExpiry, connectTimeoutMs);
    }

    private cleanupPending(): void {
        if (this.budgetTimer !== undefined) {
            clearTimeout(this.budgetTimer);
            this.budgetTimer = undefined;
        }
        this.args.signal.removeEventListener('abort', this.handleAbort);
    }

    private fail(error: Error): void {
        if (this.settled) {
            return;
        }
        this.settled = true;
        this.cleanupPending();
        this.ws.terminate();
        this.reject(error);
    }

    private readonly handleAbort = (): void => {
        this.fail(new Error('stream connect aborted'));
    };

    private readonly handleBudgetExpiry = (): void => {
        if (!this.opened) {
            this.fail(new Error('stream connect timed out'));
            return;
        }
        if (!this.identityVerified) {
            this.fail(new StreamIdentityError('node_identity_timeout'));
            return;
        }
        this.fail(new StreamSubscribeError('timeout'));
    };

    private readonly handleOpen = (): void => {
        if (this.settled || this.opened) {
            return;
        }
        this.opened = true;
        this.ws.send(buildServerInfoMessage(SERVER_INFO_ID));
    };

    private readonly handleMessage = (data: WebSocket.RawData): void => {
        const json = parseSocketFrame(data);
        if (this.subscribed && this.messageCallbacksEnabled) {
            this.args.onMessage(json);
            return;
        }
        // Once settled as a failure the socket is terminating. Every pre-active notification is also
        // consumed here, so it cannot reach dispatch, health, facts, or quorum before admission succeeds.
        if (this.settled) {
            return;
        }
        if (!this.identityVerified) {
            this.handleIdentityMessage(json);
            return;
        }
        this.handlePreSubscribeMessage(json);
    };

    private handleIdentityMessage(json: unknown): void {
        const response = parseServerInfoResponse(json, SERVER_INFO_ID);
        if (response.kind === 'ignored') {
            return;
        }
        if (response.kind === 'rejected') {
            this.fail(response.error);
            return;
        }
        if (response.nodePublicKey !== this.args.expectedNodeKey) {
            this.fail(new StreamIdentityError('node_identity_mismatch'));
            return;
        }
        if (
            response.networkId !== null &&
            this.args.expectedNetworkId !== null &&
            response.networkId !== this.args.expectedNetworkId
        ) {
            this.fail(new StreamNetworkMismatchError(this.args.expectedNetworkId, response.networkId));
            return;
        }
        this.identityVerified = true;
        this.ws.send(buildSubscribeMessage(SUBSCRIBE_ID));
    }

    private handlePreSubscribeMessage(json: unknown): void {
        if (this.settled) {
            return;
        }
        // Screen fact frames in the post-identity, pre-subscribe window. Later frames are screened by the
        // supervisor, while subscribe acknowledgements have no stream type and pass this check.
        const expected = this.args.expectedNetworkId;
        const actual = streamNetworkMismatchOf(json, expected);
        if (actual !== null && expected !== null) {
            this.fail(new StreamNetworkMismatchError(expected, actual));
            return;
        }
        if (isSubscribeSuccess(json, SUBSCRIBE_ID)) {
            this.completeSubscribe();
            return;
        }
        if (isSubscribeRejection(json, SUBSCRIBE_ID)) {
            this.fail(new StreamSubscribeError('rejected'));
        }
    }

    private completeSubscribe(): void {
        if (this.settled) {
            return;
        }
        this.subscribed = true;
        this.messageCallbacksEnabled = true;
        this.settled = true;
        this.cleanupPending();
        this.resolve({
            url: this.args.url,
            close: (code, reason) => {
                this.messageCallbacksEnabled = false;
                this.ws.close(code, reason);
            },
        });
    }

    private readonly handleClose = (code: number, reason: Buffer): void => {
        if (!this.subscribed) {
            const stage = this.identityVerified ? 'subscribe' : 'identity';
            this.fail(new Error(`socket closed before ${stage} (code ${code})`));
            return;
        }
        this.args.onClose({ code, reason: String(reason) });
    };

    private readonly handleError = (error: unknown): void => {
        const wrapped = error instanceof Error ? error : new Error(String(error));
        if (!this.subscribed) {
            this.fail(wrapped);
            return;
        }
        this.args.onError(wrapped);
    };
}

function parseSocketFrame(data: WebSocket.RawData): unknown {
    const text = String(data);
    try {
        return JSON.parse(text);
    } catch {
        // Hand the unparseable frame through as-is: the parser layer rejects it with a stable reason.
        return text;
    }
}
