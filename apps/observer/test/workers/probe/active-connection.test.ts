import { afterEach, beforeEach, describe, expect, it, jest } from '@jest/globals';
import { Result, parseNodePublicKey, type NodePublicKey } from '@vhs-plus/domain';
import type { Fact } from '@vhs-plus/facts';
import type { ConnectedPeerProbe } from '@vhs-plus/xrpl';
import type { FactWriter } from '../../../src/writer/writer.ts';
import {
    createActiveProbeConnection,
    type ActiveProbeConnectionDownKind,
} from '../../../src/workers/probe/supervisor/active-connection.ts';

function nodeKey(fill: number): NodePublicKey {
    const bytes = new Uint8Array(33).fill(fill);
    bytes[0] = 0x02;
    const parsed = parseNodePublicKey(Buffer.from(bytes).toString('base64'));
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

class FakeProbe implements ConnectedPeerProbe {
    private nextSeq = 0;
    readonly pings: number[] = [];
    closed = false;
    private pongCb: (seq: number) => void = () => {};
    private closeCb: (info: { code: number | null }) => void = () => {};
    private errorCb: (err: Error) => void = () => {};

    ping(): number | null {
        if (this.closed) {
            return null;
        }
        const seq = this.nextSeq++;
        this.pings.push(seq);
        return seq;
    }

    onPong(cb: (seq: number) => void): void {
        this.pongCb = cb;
    }

    onClose(cb: (info: { code: number | null }) => void): void {
        this.closeCb = cb;
    }

    onError(cb: (err: Error) => void): void {
        this.errorCb = cb;
    }

    close(): void {
        this.closed = true;
    }

    emitPong(seq: number): void {
        this.pongCb(seq);
    }

    emitClose(): void {
        this.closeCb({ code: null });
    }

    emitError(error: Error): void {
        this.errorCb(error);
    }
}

interface ConnectionOverrides {
    readonly random?: () => number;
    readonly pingIntervalMs?: number;
    readonly pongTimeoutMs?: number;
}

let clockMs = 0;
const now = (): Date => new Date(clockMs);

function makeConnection(overrides: ConnectionOverrides = {}) {
    const probe = new FakeProbe();
    const facts: Fact[] = [];
    const writer: FactWriter = { enqueue: (fact) => facts.push(fact) };
    const downKinds: ActiveProbeConnectionDownKind[] = [];
    const connection = createActiveProbeConnection({
        probe,
        nodePublicKey: nodeKey(1),
        writer,
        now,
        random: overrides.random ?? (() => 0.5),
        pingIntervalMs: overrides.pingIntervalMs ?? 15_000,
        pongTimeoutMs: overrides.pongTimeoutMs ?? 1_000,
        onDown: (_connection, kind) => downKinds.push(kind),
    });
    return { connection, probe, facts, downKinds };
}

const probeFacts = (facts: readonly Fact[]) =>
    facts.filter((fact): fact is Extract<Fact, { factType: 'node_probe' }> => fact.factType === 'node_probe');

describe('ActiveProbeConnection', () => {
    beforeEach(() => {
        jest.useFakeTimers();
        clockMs = 1_000_000;
    });

    afterEach(() => {
        jest.useRealTimers();
    });

    it('enqueues success with the measured RTT for a matching pong', () => {
        const { connection, probe, facts } = makeConnection();

        jest.advanceTimersByTime(15_000);
        expect(probe.pings).toEqual([0]);

        clockMs += 37;
        probe.emitPong(0);

        expect(probeFacts(facts)).toEqual([
            expect.objectContaining({
                payload: expect.objectContaining({ result: 'success', rttMs: 37, nodePublicKey: nodeKey(1) }),
            }),
        ]);
        connection.close();
    });

    it('enqueues timeout, consumes the sequence, and keeps the connection open', () => {
        const { connection, probe, facts } = makeConnection();

        jest.advanceTimersByTime(15_000);
        jest.advanceTimersByTime(1_000);

        expect(probeFacts(facts)).toEqual([
            expect.objectContaining({ payload: expect.objectContaining({ result: 'timeout', rttMs: null }) }),
        ]);
        expect(probe.closed).toBe(false);

        probe.emitPong(0);
        expect(probeFacts(facts)).toHaveLength(1);
        connection.close();
    });

    it('reports only the first close or error callback', () => {
        const { connection, probe, downKinds } = makeConnection();

        probe.emitError(new Error('socket reset'));
        probe.emitClose();

        expect(probe.closed).toBe(true);
        expect(downKinds).toEqual(['error']);
        connection.close();
    });

    it('uses deterministic minimum ping jitter', () => {
        const { connection, probe } = makeConnection({ random: () => 0, pingIntervalMs: 1_000 });

        jest.advanceTimersByTime(799);
        expect(probe.pings).toHaveLength(0);
        jest.advanceTimersByTime(1);
        expect(probe.pings).toEqual([0]);
        connection.close();
    });

    it('keeps maximum positive ping jitter within the Node timer ceiling', () => {
        const { connection, probe } = makeConnection({
            random: () => 1 - Number.EPSILON,
            pingIntervalMs: 1_789_569_706,
        });

        jest.advanceTimersByTime(2_147_483_646);
        expect(probe.pings).toHaveLength(0);
        jest.advanceTimersByTime(1);
        expect(probe.pings).toEqual([0]);
        connection.close();
    });

    it('close clears pending ping and pong timers', () => {
        const { connection, probe, facts, downKinds } = makeConnection();

        jest.advanceTimersByTime(15_000);
        connection.close();
        jest.advanceTimersByTime(60_000);

        expect(probe.pings).toEqual([0]);
        expect(probeFacts(facts)).toHaveLength(0);
        expect(downKinds).toHaveLength(0);
    });
});
