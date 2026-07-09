// Streaming drain of the post-upgrade XRPL peer byte stream. Right after the handshake a real rippled
// peer pushes its firehose: manifests, validator-list collections, then live transaction/proposal/
// validation traffic, in frames up to `kMaximumMessageSize` (64 MiB). The probe only cares about
// TMPing/TMPong, so this reader parses each frame header incrementally and DISCARDS every non-ping
// payload as its bytes arrive, never materializing a large frame in memory. It only ever retains a
// partial 6-byte header or one small (<= 1 KiB) ping payload.
//
// This replaces the client's old `frameBuffer = Buffer.concat([frameBuffer, chunk])` per-`data`-event
// accumulation, which was O(n^2) in frame size (a 60 MiB frame arriving in ~16 KiB TLS records copies
// tens of GiB) and, because every probe socket shares one Node event loop, stalled that loop long
// enough to trip the connect/handshake/pong timeouts of *other* connections. That, not per-connection
// head-of-line blocking, is what collapsed a healthy 300-endpoint scan to a handful of pongs. Skipping
// is linear and allocation-free, so one peer's large frame no longer starves the rest, and ping/pong
// frames decode immediately even when they trail a large frame that is still being skipped.
import { decodeTMPing, HEADER_BYTES, MT_PING, parseFrameHeader, ProbeFrameError, PT_PING } from './frame.ts';

/** A real TMPing is a handful of bytes; a frame that claims to be a ping but is larger is skipped, not buffered. */
const MAX_PING_PAYLOAD_BYTES = 1024;

export interface FrameReaderCallbacks {
    /** Inbound `ptPING` seq: the caller must write a `ptPONG` of the same seq (rippled drops a silent peer). */
    readonly onPing: (seq: number) => void;
    /** Inbound `ptPONG` seq: the echo of one of our pings. */
    readonly onPong: (seq: number) => void;
    /** A protocol error (compressed/reserved header, corruption). The reader is now terminal; the caller tears down. */
    readonly onError: (err: ProbeFrameError) => void;
}

/**
 * Best-effort drain counters so a missing pong can be attributed to peer traffic, not reader buffering.
 * `maxBufferedBytes` is the peak bytes ever retained: it stays bounded by one header plus one ping
 * payload no matter how large the skipped frames are, which is what removes the event-loop stall.
 */
export interface FrameReaderStats {
    readonly skippedFrames: number;
    readonly skippedBytes: number;
    readonly largestSkippedFrameBytes: number;
    readonly maxBufferedBytes: number;
}

export interface FrameReader {
    /** Feed post-upgrade bytes. Decodes ping/pong immediately; skips other frames without buffering. */
    push(chunk: Buffer): void;
    stats(): FrameReaderStats;
}

/** Build a streaming frame reader. Callbacks fire synchronously during {@link FrameReader.push}. */
export function createFrameReader(callbacks: FrameReaderCallbacks): FrameReader {
    return new StreamingFrameReader(callbacks);
}

/**
 * `header`: fill a fixed 6-byte scratch, then classify the frame. `skip`: discard `remaining` non-ping
 * payload bytes, retaining none. `ping`: fill a small payload buffer of `pingNeeded` bytes, then decode.
 */
type Mode = 'header' | 'skip' | 'ping';

class StreamingFrameReader implements FrameReader {
    private readonly callbacks: FrameReaderCallbacks;
    private mode: Mode = 'header';
    private errored = false;

    private readonly header = Buffer.alloc(HEADER_BYTES);
    private headerLen = 0;
    private remaining = 0;
    private readonly ping = Buffer.alloc(MAX_PING_PAYLOAD_BYTES);
    private pingNeeded = 0;
    private pingLen = 0;

    private skippedFrames = 0;
    private skippedBytes = 0;
    private largestSkippedFrameBytes = 0;
    private maxBufferedBytes = 0;

    constructor(callbacks: FrameReaderCallbacks) {
        this.callbacks = callbacks;
    }

    push(chunk: Buffer): void {
        if (this.errored) {
            return; // a protocol error is terminal: the caller has torn the socket down
        }
        try {
            let offset = 0;
            const end = chunk.length;
            // Every iteration either advances `offset` or changes `mode`, so this always makes progress
            // and terminates: `header`/`ping` fills consume >= 1 byte while bytes remain, `skip` consumes
            // its bytes or (at 0 remaining) flips back to `header`.
            while (offset < end) {
                if (this.mode === 'header') {
                    offset = this.fillHeader(chunk, offset, end);
                    if (this.headerLen < HEADER_BYTES) {
                        return; // header split across chunks: wait for the rest
                    }
                    this.beginFrame();
                } else if (this.mode === 'skip') {
                    offset = this.skip(offset, end);
                } else {
                    offset = this.fillPing(chunk, offset, end);
                    if (this.pingLen < this.pingNeeded) {
                        return; // ping payload split across chunks: wait for the rest
                    }
                    this.completePing();
                }
            }
        } catch (err) {
            this.fail(err);
        }
    }

    stats(): FrameReaderStats {
        return {
            skippedFrames: this.skippedFrames,
            skippedBytes: this.skippedBytes,
            largestSkippedFrameBytes: this.largestSkippedFrameBytes,
            maxBufferedBytes: this.maxBufferedBytes,
        };
    }

    private fillHeader(chunk: Buffer, offset: number, end: number): number {
        const take = Math.min(HEADER_BYTES - this.headerLen, end - offset);
        chunk.copy(this.header, this.headerLen, offset, offset + take);
        this.headerLen += take;
        this.observeBuffered(this.headerLen);
        return offset + take;
    }

    private beginFrame(): void {
        const { payloadLength, messageType } = parseFrameHeader(this.header);
        this.headerLen = 0;
        if (messageType === MT_PING && payloadLength <= MAX_PING_PAYLOAD_BYTES) {
            this.mode = 'ping';
            this.pingNeeded = payloadLength;
            this.pingLen = 0;
            return;
        }
        // Non-ping, or an implausibly large "ping": drain the payload without ever holding it.
        this.mode = 'skip';
        this.remaining = payloadLength;
        this.skippedFrames += 1;
        this.skippedBytes += payloadLength;
        if (payloadLength > this.largestSkippedFrameBytes) {
            this.largestSkippedFrameBytes = payloadLength;
        }
    }

    private skip(offset: number, end: number): number {
        // The whole point of streaming: advance past payload bytes without ever reading or copying them.
        const take = Math.min(this.remaining, end - offset);
        this.remaining -= take;
        if (this.remaining === 0) {
            this.mode = 'header';
        }
        return offset + take;
    }

    private fillPing(chunk: Buffer, offset: number, end: number): number {
        const take = Math.min(this.pingNeeded - this.pingLen, end - offset);
        chunk.copy(this.ping, this.pingLen, offset, offset + take);
        this.pingLen += take;
        this.observeBuffered(this.pingLen);
        return offset + take;
    }

    private completePing(): void {
        const decoded = decodeTMPing(this.ping.subarray(0, this.pingNeeded));
        this.mode = 'header';
        if (decoded.seq === null) {
            return; // malformed/seqless TMPing: tolerated, no reply and no measurement
        }
        if (decoded.pingType === PT_PING) {
            this.callbacks.onPing(decoded.seq);
        } else {
            this.callbacks.onPong(decoded.seq);
        }
    }

    private observeBuffered(bytes: number): void {
        if (bytes > this.maxBufferedBytes) {
            this.maxBufferedBytes = bytes;
        }
    }

    private fail(err: unknown): void {
        this.errored = true;
        this.mode = 'header';
        this.callbacks.onError(err instanceof ProbeFrameError ? err : new ProbeFrameError(String(err)));
    }
}
