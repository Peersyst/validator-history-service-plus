// Hand-rolled, tolerant codec for the two XRPL peer-protocol frames the probe needs: TMPing (ptPING)
// and its reply (ptPONG). Only these two are produced; every other message type is decoded just far
// enough to skip it. Wire bytes are untrusted boundary data.

/** XRPL peer message type for `TMPing` (rippled `protocol.proto` mtPING). */
export const MT_PING = 3;
/** `TMPing.pingType` value requesting a reply. */
export const PT_PING = 0;
/** `TMPing.pingType` value marking a reply. */
export const PT_PONG = 1;

/** The 6-byte uncompressed XRPL peer frame header: 4-byte payload length + 2-byte message type. */
export const HEADER_BYTES = 6;
/** High bit of the first length byte flags a compressed frame; we never advertise compression. */
const COMPRESSED_FLAG = 0x80;
/**
 * rippled's `parseMessageHeader` accepts an uncompressed frame only when `(byte0 & 0xFC) == 0`: the top
 * 6 header bits are reserved and must be zero. The low 26 bits are the payload length, so a valid
 * uncompressed frame is always under `kMaximumMessageSize` (64 MiB); a set reserved bit is corruption
 * or a lost frame boundary, not a real length.
 */
const RESERVED_HEADER_BITS = 0xfc;

/** A malformed or unsupported (e.g. compressed) probe frame. Thrown from {@link decodeFrame}. */
export class ProbeFrameError extends Error {
    constructor(message: string) {
        super(message);
        this.name = 'ProbeFrameError';
    }
}

/** Encode a `TMPing{type=ptPING, seq}` frame: header + `08 00 10 <varint seq>`. */
export function encodePingFrame(seq: number): Buffer {
    return encodePingLikeFrame(PT_PING, seq);
}

/** Encode a `TMPing{type=ptPONG, seq}` frame: header + `08 01 10 <varint seq>`. */
export function encodePongFrame(seq: number): Buffer {
    return encodePingLikeFrame(PT_PONG, seq);
}

function encodePingLikeFrame(pingType: 0 | 1, seq: number): Buffer {
    // TMPing: field 1 (type, varint) then field 2 (seq, varint). Tags: (1<<3)|0 = 0x08, (2<<3)|0 = 0x10.
    const payload = Buffer.concat([Buffer.from([0x08, pingType, 0x10]), encodeVarint(seq)]);
    const header = Buffer.alloc(HEADER_BYTES);
    header.writeUInt32BE(payload.length, 0);
    header.writeUInt16BE(MT_PING, 4);
    return Buffer.concat([header, payload]);
}

/** One decoded frame from the front of a read buffer. `need-more` means the frame is not fully buffered. */
export type DecodedFrame =
    | { readonly kind: 'ping'; readonly pingType: 0 | 1; readonly seq: number | null }
    | { readonly kind: 'other'; readonly messageType: number }
    | { readonly kind: 'need-more' };

/**
 * Parse a 6-byte uncompressed frame header (`buf` must hold at least {@link HEADER_BYTES}) into its
 * payload length and message type. Throws {@link ProbeFrameError} on a compressed frame (high bit of
 * byte 0, per rippled `parseMessageHeader`, which switches to a 10-byte compressed header we never
 * negotiate) and on any frame whose reserved top 6 header bits are not all zero. Rejecting the reserved
 * bits rather than masking them turns a lost frame boundary into a clean protocol error the caller can
 * close and retry on, instead of silently reading a garbage length. Because the 26-bit length cannot
 * express 64 MiB or more, a header that survives this check is always under rippled's
 * `kMaximumMessageSize`; anything larger necessarily sets a reserved bit and is rejected here.
 */
export function parseFrameHeader(buf: Buffer): { readonly payloadLength: number; readonly messageType: number } {
    const flags = buf.readUInt8(0);
    if ((flags & COMPRESSED_FLAG) !== 0) {
        throw new ProbeFrameError('compressed frame received but compression is not advertised');
    }
    if ((flags & RESERVED_HEADER_BITS) !== 0) {
        throw new ProbeFrameError('invalid uncompressed frame header: reserved length bits set');
    }
    // Reserved top 6 bits verified zero above, so the full 32-bit read is the 26-bit payload length.
    const payloadLength = buf.readUInt32BE(0);
    const messageType = buf.readUInt16BE(4);
    return { payloadLength, messageType };
}

/**
 * Decode one frame from the front of `buf`. Returns `bytesConsumed` on `ping`/`other` so the caller can
 * advance its read buffer; `need-more` when the header or payload is not fully buffered yet. Throws
 * {@link ProbeFrameError} via {@link parseFrameHeader} on a compressed or reserved-bit header. `TMPing`
 * is decoded by scanning protobuf fields by tag, tolerating and skipping unknown fields. This buffers a
 * whole frame before yielding; the post-upgrade probe stream is drained incrementally by the streaming
 * frame reader instead, so this stays a pure single-frame codec for tests and one-shot decoding.
 */
export function decodeFrame(buf: Buffer): DecodedFrame & { readonly bytesConsumed?: number } {
    if (buf.length < HEADER_BYTES) {
        return { kind: 'need-more' };
    }
    const { payloadLength, messageType } = parseFrameHeader(buf);
    const frameLength = HEADER_BYTES + payloadLength;
    if (buf.length < frameLength) {
        return { kind: 'need-more' };
    }
    const payload = buf.subarray(HEADER_BYTES, frameLength);
    if (messageType !== MT_PING) {
        return { kind: 'other', messageType, bytesConsumed: frameLength };
    }
    const ping = decodeTMPing(payload);
    return { kind: 'ping', pingType: ping.pingType, seq: ping.seq, bytesConsumed: frameLength };
}

/** Read `TMPing.type` (field 1) and `TMPing.seq` (field 2), skipping unknown fields (forward-compatible). */
export function decodeTMPing(payload: Buffer): { readonly pingType: 0 | 1; readonly seq: number | null } {
    let offset = 0;
    let pingType: 0 | 1 = PT_PING;
    let seq: number | null = null;
    while (offset < payload.length) {
        const tag = readVarint(payload, offset);
        if (tag === null) {
            break;
        }
        offset = tag.next;
        const fieldNumber = tag.value >>> 3;
        const wireType = tag.value & 0x07;
        if (wireType === 0) {
            const value = readVarint(payload, offset);
            if (value === null) {
                break;
            }
            offset = value.next;
            if (fieldNumber === 1) {
                pingType = value.value === PT_PONG ? PT_PONG : PT_PING;
            } else if (fieldNumber === 2) {
                seq = value.value;
            }
            continue;
        }
        const skipped = skipField(payload, offset, wireType);
        if (skipped === null) {
            break;
        }
        offset = skipped;
    }
    return { pingType, seq };
}

/** Advance past a non-varint protobuf field (64-bit, length-delimited, 32-bit); null if truncated. */
function skipField(buf: Buffer, offset: number, wireType: number): number | null {
    if (wireType === 1) {
        return offset + 8 <= buf.length ? offset + 8 : null;
    }
    if (wireType === 5) {
        return offset + 4 <= buf.length ? offset + 4 : null;
    }
    if (wireType === 2) {
        const length = readVarint(buf, offset);
        if (length === null) {
            return null;
        }
        const end = length.next + length.value;
        return end <= buf.length ? end : null;
    }
    return null;
}

/** Read a base-128 varint at `offset`; null if it runs off the end or exceeds a safe integer. */
function readVarint(buf: Buffer, offset: number): { readonly value: number; readonly next: number } | null {
    let value = 0;
    let shift = 1;
    let position = offset;
    while (position < buf.length) {
        const byte = buf[position];
        if (byte === undefined) {
            return null;
        }
        value += (byte & 0x7f) * shift;
        position += 1;
        if ((byte & 0x80) === 0) {
            return { value, next: position };
        }
        shift *= 128;
        if (!Number.isSafeInteger(value + shift)) {
            return null;
        }
    }
    return null;
}

/** Encode a non-negative integer as a base-128 varint. */
function encodeVarint(value: number): Buffer {
    const bytes: number[] = [];
    let remaining = value;
    do {
        let byte = remaining % 128;
        remaining = Math.floor(remaining / 128);
        if (remaining > 0) {
            byte |= 0x80;
        }
        bytes.push(byte);
    } while (remaining > 0);
    return Buffer.from(bytes);
}
