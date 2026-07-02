import WebSocket from 'ws';
import { buildSubscribeMessage, isSubscribeRejection, isSubscribeSuccess, SUBSCRIBE_ID } from './subscribe.ts';

/** Options for building a stream client. `WebSocketImpl` is an injection seam for tests. */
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

/** One subscribed socket. Closing is fire-and-forget. Outcomes arrive through the connect callbacks. */
export interface ConnectedXrplStream {
    readonly url: string;
    close(code?: number, reason?: string): void;
}

export interface XrplStreamConnectArgs {
    readonly url: string;
    readonly signal: AbortSignal;
    readonly onSubscribed: () => void;
    readonly onMessage: (json: unknown) => void;
    readonly onClose: (event: { readonly code: number; readonly reason: string }) => void;
    readonly onError: (error: Error) => void;
}

/**
 * One socket, one subscription. `connect` resolves only after the node acknowledges the public
 * subscribe command, and it never reconnects internally: the app supervisor owns active set policy.
 */
export interface XrplStreamClient {
    connect(args: XrplStreamConnectArgs): Promise<ConnectedXrplStream>;
}

/** Build the production stream client over `ws`, with the VHS-proven handshake timeout behavior. */
export function createXrplStreamClient(opts: XrplStreamClientOptions): XrplStreamClient {
    const WebSocketImpl = opts.WebSocketImpl ?? WebSocket;
    return {
        connect(args: XrplStreamConnectArgs): Promise<ConnectedXrplStream> {
            if (args.signal.aborted) {
                return Promise.reject(new Error('stream connect aborted'));
            }
            return new StreamSubscribeAttempt(args, opts.connectTimeoutMs, WebSocketImpl).result;
        },
    };
}

/** Owns the mutable state for one socket from construction through subscribe acknowledgement. */
class StreamSubscribeAttempt {
    readonly result: Promise<ConnectedXrplStream>;

    private readonly args: XrplStreamConnectArgs;
    private readonly connectTimeoutMs: number;
    private readonly ws: WebSocket;
    private readonly resolve: (stream: ConnectedXrplStream) => void;
    private readonly reject: (error: Error) => void;
    private subscribed = false;
    private settled = false;
    private subscribeTimer: NodeJS.Timeout | undefined;

    constructor(args: XrplStreamConnectArgs, connectTimeoutMs: number, WebSocketImpl: typeof WebSocket) {
        this.args = args;
        this.connectTimeoutMs = connectTimeoutMs;
        let resolve!: (stream: ConnectedXrplStream) => void;
        let reject!: (error: Error) => void;
        this.result = new Promise((res, rej) => {
            resolve = res;
            reject = rej;
        });
        this.resolve = resolve;
        this.reject = reject;
        this.ws = new WebSocketImpl(args.url, { handshakeTimeout: connectTimeoutMs });
        this.args.signal.addEventListener('abort', this.handleAbort, { once: true });
        this.ws.on('open', this.handleOpen);
        this.ws.on('message', this.handleMessage);
        this.ws.on('close', this.handleClose);
        this.ws.on('error', this.handleError);
    }

    private cleanupPending(): void {
        if (this.subscribeTimer !== undefined) {
            clearTimeout(this.subscribeTimer);
            this.subscribeTimer = undefined;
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

    private readonly handleOpen = (): void => {
        this.ws.send(buildSubscribeMessage(SUBSCRIBE_ID));
        this.subscribeTimer = setTimeout(() => {
            this.fail(new StreamSubscribeError('timeout'));
        }, this.connectTimeoutMs);
    };

    private readonly handleMessage = (data: WebSocket.RawData): void => {
        const json = parseSocketFrame(data);

        if (this.subscribed) {
            this.args.onMessage(json);
            return;
        }
        this.handlePreSubscribeMessage(json);
    };

    private handlePreSubscribeMessage(json: unknown): void {
        if (isSubscribeSuccess(json, SUBSCRIBE_ID)) {
            this.completeSubscribe();
            return;
        }
        if (isSubscribeRejection(json, SUBSCRIBE_ID)) {
            this.fail(new StreamSubscribeError('rejected'));
        }
    }

    private completeSubscribe(): void {
        this.subscribed = true;
        this.settled = true;
        this.cleanupPending();
        this.args.onSubscribed();
        this.resolve({ url: this.args.url, close: (code, reason) => this.ws.close(code, reason) });
    }

    private readonly handleClose = (code: number, reason: Buffer): void => {
        if (!this.subscribed) {
            this.fail(new Error(`socket closed before subscribe (code ${code})`));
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
