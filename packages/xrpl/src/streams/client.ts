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
    private readonly ws: WebSocket;
    private readonly resolve: (stream: ConnectedXrplStream) => void;
    private readonly reject: (error: Error) => void;
    private opened = false;
    private subscribed = false;
    private settled = false;
    // One shared deadline for the whole connect. Armed at construction so a slow handshake and a slow
    // subscribe spend the same budget: the total time to settle never exceeds connectTimeoutMs (not ~2x).
    private budgetTimer: NodeJS.Timeout | undefined;

    constructor(args: XrplStreamConnectArgs, connectTimeoutMs: number, WebSocketImpl: typeof WebSocket) {
        this.args = args;
        let resolve!: (stream: ConnectedXrplStream) => void;
        let reject!: (error: Error) => void;
        this.result = new Promise((res, rej) => {
            resolve = res;
            reject = rej;
        });
        this.resolve = resolve;
        this.reject = reject;
        // At construction the remaining budget is the full timeout, so ws gets connectTimeoutMs to
        // complete the TCP/WS handshake. Whatever it spends is deducted from the shared deadline below.
        this.ws = new WebSocketImpl(args.url, { handshakeTimeout: connectTimeoutMs });
        this.args.signal.addEventListener('abort', this.handleAbort, { once: true });
        this.ws.on('open', this.handleOpen);
        this.ws.on('message', this.handleMessage);
        this.ws.on('close', this.handleClose);
        this.ws.on('error', this.handleError);
        // The subscribe wait is the time left after the handshake: the deadline keeps running from here,
        // it is not restarted on open, so handshake plus subscribe stay inside one connectTimeoutMs.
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
        // Before open the handshake never finished; after open the subscribe command never acknowledged.
        this.fail(this.opened ? new StreamSubscribeError('timeout') : new Error('stream connect timed out'));
    };

    private readonly handleOpen = (): void => {
        this.opened = true;
        this.ws.send(buildSubscribeMessage(SUBSCRIBE_ID));
    };

    private readonly handleMessage = (data: WebSocket.RawData): void => {
        if (this.subscribed) {
            this.args.onMessage(parseSocketFrame(data));
            return;
        }
        // Once settled as a failure the socket is terminating: drop late pre-subscribe frames so a
        // success arriving after fail() can never resolve a connection the supervisor was told rejected.
        if (this.settled) {
            return;
        }
        this.handlePreSubscribeMessage(parseSocketFrame(data));
    };

    private handlePreSubscribeMessage(json: unknown): void {
        if (this.settled) {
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
