import { describe, expect, it } from '@jest/globals';
import { createFrameReader, type FrameReader, type FrameReaderCallbacks } from '../../src/probe/frame-reader.ts';
import { encodePingFrame, encodePongFrame, HEADER_BYTES, MT_PING, ProbeFrameError } from '../../src/probe/frame.ts';

/** A reader wired to capture every callback so a test can assert on decoded pings/pongs and errors. */
function makeReader(): {
    reader: FrameReader;
    pings: number[];
    pongs: number[];
    errors: ProbeFrameError[];
} {
    const pings: number[] = [];
    const pongs: number[] = [];
    const errors: ProbeFrameError[] = [];
    const callbacks: FrameReaderCallbacks = {
        onPing: (seq) => pings.push(seq),
        onPong: (seq) => pongs.push(seq),
        onError: (err) => errors.push(err),
    };
    return { reader: createFrameReader(callbacks), pings, pongs, errors };
}

/** Build a 6-byte header for an arbitrary message type and payload length (top bits included as-is). */
function frameHeader(messageType: number, payloadLength: number): Buffer {
    const header = Buffer.alloc(HEADER_BYTES);
    header.writeUInt32BE(payloadLength, 0);
    header.writeUInt16BE(messageType, 4);
    return header;
}

/** Feed `total` filler bytes through the reader in `chunkSize` pushes, reusing one buffer (no huge alloc). */
function feedBytes(reader: FrameReader, total: number, chunkSize: number): void {
    const chunk = Buffer.alloc(chunkSize);
    let sent = 0;
    while (sent < total) {
        const take = Math.min(chunkSize, total - sent);
        reader.push(take === chunkSize ? chunk : chunk.subarray(0, take));
        sent += take;
    }
}

describe('createFrameReader', () => {
    it('surfaces an inbound ptPONG as onPong and an inbound ptPING as onPing', () => {
        const { reader, pings, pongs } = makeReader();
        reader.push(encodePongFrame(42));
        reader.push(encodePingFrame(9));
        expect(pongs).toEqual([42]);
        expect(pings).toEqual([9]);
    });

    it('skips a huge non-ping frame without ever buffering its payload', () => {
        const { reader, pings, pongs, errors } = makeReader();
        const huge = 40 * 1024 * 1024; // 40 MiB, well past any buffer the reader holds, under the 64 MiB ceiling
        reader.push(frameHeader(MT_PING + 1, huge)); // any non-ping type
        feedBytes(reader, huge, 64 * 1024);

        expect(pings).toEqual([]);
        expect(pongs).toEqual([]);
        expect(errors).toEqual([]);
        const stats = reader.stats();
        expect(stats.skippedFrames).toBe(1);
        expect(stats.skippedBytes).toBe(huge);
        expect(stats.largestSkippedFrameBytes).toBe(huge);
        // The property that fixes the bug: peak retained bytes stay bounded by one header, never the payload.
        expect(stats.maxBufferedBytes).toBeLessThanOrEqual(HEADER_BYTES);
    });

    it('decodes a pong that trails a large skipped frame within the same chunk', () => {
        const { reader, pongs } = makeReader();
        const skipLen = 4096;
        reader.push(frameHeader(2, skipLen));
        // Last skip bytes and the pong arrive in one chunk: the reader must resume at the exact boundary.
        reader.push(Buffer.concat([Buffer.alloc(skipLen), encodePongFrame(7)]));
        expect(pongs).toEqual([7]);
        expect(reader.stats().skippedFrames).toBe(1);
    });

    it('reassembles a frame whose header is split across chunks', () => {
        const { reader, pings } = makeReader();
        const frame = encodePingFrame(5);
        reader.push(frame.subarray(0, 3)); // partial header
        expect(pings).toEqual([]);
        reader.push(frame.subarray(3));
        expect(pings).toEqual([5]);
    });

    it('reassembles a ping whose payload is split across chunks', () => {
        const { reader, pongs } = makeReader();
        const frame = encodePongFrame(11);
        reader.push(frame.subarray(0, HEADER_BYTES + 2)); // header + part of the payload
        expect(pongs).toEqual([]);
        reader.push(frame.subarray(HEADER_BYTES + 2));
        expect(pongs).toEqual([11]);
    });

    it('reports a compressed frame as a protocol error instead of throwing', () => {
        const { reader, errors } = makeReader();
        reader.push(Buffer.from([0x80, 0x00, 0x00, 0x04, 0x00, 0x03, 0x08, 0x00, 0x10, 0x00]));
        expect(errors).toHaveLength(1);
        expect(errors[0]).toBeInstanceOf(ProbeFrameError);
    });

    it('rejects a header declaring 64 MiB or more (a reserved length bit is set)', () => {
        const { reader, errors } = makeReader();
        reader.push(frameHeader(2, 64 * 1024 * 1024)); // 0x04000000: byte 0 = 0x04, a reserved bit
        expect(errors).toHaveLength(1);
        expect(errors[0]).toBeInstanceOf(ProbeFrameError);
    });

    it('tolerates a seqless TMPing: no reply, no measurement, no error', () => {
        const { reader, pings, pongs, errors } = makeReader();
        // MT_PING with a type field and a seq tag but no seq varint -> decodeTMPing yields seq null.
        const payload = Buffer.from([0x08, 0x00, 0x10]);
        reader.push(Buffer.concat([frameHeader(MT_PING, payload.length), payload]));
        expect(pings).toEqual([]);
        expect(pongs).toEqual([]);
        expect(errors).toEqual([]);
    });

    it('does not hang or over-read on a never-terminating seq varint', () => {
        const { reader, pings, pongs, errors } = makeReader();
        const payload = Buffer.from([0x08, 0x00, 0x10, 0x80, 0x80, 0x80, 0x80]); // seq varint never terminates
        reader.push(Buffer.concat([frameHeader(MT_PING, payload.length), payload]));
        expect(pings).toEqual([]);
        expect(pongs).toEqual([]);
        expect(errors).toEqual([]);
    });

    it('is terminal after a protocol error: later frames are ignored', () => {
        const { reader, pongs, errors } = makeReader();
        reader.push(Buffer.from([0x80, 0x00, 0x00, 0x04, 0x00, 0x03, 0x08, 0x00, 0x10, 0x00])); // compressed
        reader.push(encodePongFrame(7)); // a valid pong after the error must be dropped
        expect(errors).toHaveLength(1);
        expect(pongs).toEqual([]);
    });

    it('accounts every skipped frame in stats', () => {
        const { reader } = makeReader();
        reader.push(Buffer.concat([frameHeader(2, 10), Buffer.alloc(10)]));
        reader.push(Buffer.concat([frameHeader(41, 25), Buffer.alloc(25)]));
        const stats = reader.stats();
        expect(stats.skippedFrames).toBe(2);
        expect(stats.skippedBytes).toBe(35);
        expect(stats.largestSkippedFrameBytes).toBe(25);
    });
});
