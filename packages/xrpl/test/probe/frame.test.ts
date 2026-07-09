import { describe, expect, it } from '@jest/globals';
import {
    decodeFrame,
    encodePingFrame,
    encodePongFrame,
    MT_PING,
    ProbeFrameError,
    PT_PING,
    PT_PONG,
} from '../../src/probe/frame.ts';

describe('encodePingFrame / encodePongFrame', () => {
    it('produces the exact ptPING byte fixture [00 00 00 04][00 03][08 00 10 00]', () => {
        expect(encodePingFrame(0)).toEqual(Buffer.from([0x00, 0x00, 0x00, 0x04, 0x00, 0x03, 0x08, 0x00, 0x10, 0x00]));
    });

    it('produces the exact ptPONG byte fixture [00 00 00 04][00 03][08 01 10 00]', () => {
        expect(encodePongFrame(0)).toEqual(Buffer.from([0x00, 0x00, 0x00, 0x04, 0x00, 0x03, 0x08, 0x01, 0x10, 0x00]));
    });

    it('encodes a multi-byte varint seq (300 = AC 02)', () => {
        expect(encodePingFrame(300)).toEqual(
            Buffer.from([0x00, 0x00, 0x00, 0x05, 0x00, 0x03, 0x08, 0x00, 0x10, 0xac, 0x02]),
        );
    });
});

describe('decodeFrame', () => {
    it('round-trips an encoded ping', () => {
        expect(decodeFrame(encodePingFrame(7))).toEqual({ kind: 'ping', pingType: PT_PING, seq: 7, bytesConsumed: 10 });
    });

    it('round-trips an encoded pong', () => {
        expect(decodeFrame(encodePongFrame(42))).toMatchObject({ kind: 'ping', pingType: PT_PONG, seq: 42 });
    });

    it('tolerates an unknown varint protobuf field between type and seq', () => {
        // TMPing: field1 type=0, field3 (unknown varint) = 5, field2 seq=7.
        const payload = Buffer.from([0x08, 0x00, 0x18, 0x05, 0x10, 0x07]);
        const frame = Buffer.concat([Buffer.from([0x00, 0x00, 0x00, payload.length, 0x00, MT_PING]), payload]);
        expect(decodeFrame(frame)).toMatchObject({ kind: 'ping', pingType: PT_PING, seq: 7 });
    });

    it('tolerates an unknown length-delimited protobuf field', () => {
        // TMPing: field1 type=1(pong), field4 (unknown, length-delimited, 2 bytes), field2 seq=9.
        const payload = Buffer.from([0x08, 0x01, 0x22, 0x02, 0xaa, 0xbb, 0x10, 0x09]);
        const frame = Buffer.concat([Buffer.from([0x00, 0x00, 0x00, payload.length, 0x00, MT_PING]), payload]);
        expect(decodeFrame(frame)).toMatchObject({ kind: 'ping', pingType: PT_PONG, seq: 9 });
    });

    it('returns other with bytesConsumed for a non-ping message type', () => {
        const payload = Buffer.from([0xde, 0xad]);
        const frame = Buffer.concat([Buffer.from([0x00, 0x00, 0x00, payload.length, 0x00, 0x02]), payload]);
        expect(decodeFrame(frame)).toEqual({ kind: 'other', messageType: 2, bytesConsumed: 8 });
    });

    it('throws ProbeFrameError on a compressed frame (high bit set)', () => {
        const frame = Buffer.from([0x80, 0x00, 0x00, 0x04, 0x00, 0x03, 0x08, 0x00, 0x10, 0x00]);
        expect(() => decodeFrame(frame)).toThrow(ProbeFrameError);
    });

    it('returns need-more on a truncated header', () => {
        expect(decodeFrame(Buffer.from([0x00, 0x00, 0x00]))).toEqual({ kind: 'need-more' });
    });

    it('returns need-more on a truncated payload', () => {
        // Header declares a 4-byte payload but only 2 bytes follow.
        const frame = Buffer.from([0x00, 0x00, 0x00, 0x04, 0x00, 0x03, 0x08, 0x00]);
        expect(decodeFrame(frame)).toEqual({ kind: 'need-more' });
    });
});
