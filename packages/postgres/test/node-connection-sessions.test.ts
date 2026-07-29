import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import * as nodeConnectionSessions from '../src/repositories/node-connection-sessions.ts';
import * as nodeIdentities from '../src/repositories/node-identities.ts';
import { node, nodeConnectionSession } from '../src/schema/index.ts';
import { describeDb, expectRejectsWithCode, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

describeDb('node connection sessions', () => {
    let h: TestDb;

    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
    });

    afterAll(async () => {
        await h?.stop();
    });

    const sessionNodeKey = 'NS1' as never;
    const t = (s: string): Date => new Date(`2026-05-01T00:00:${s}.000Z`);

    function start(over: Partial<Parameters<typeof nodeConnectionSessions.openNodeConnectionSession>[1]> = {}) {
        return {
            nodePublicKey: sessionNodeKey,
            endpointUrl: 'wss://198.51.100.7:51233',
            openedAt: t('01'),
            ...over,
        };
    }

    it('openNodeConnectionSession inserts the node anchor and one open session', async () => {
        const opened = await nodeConnectionSessions.openNodeConnectionSession(h.db, start());

        expect(opened.supersededSessionId).toBeNull();
        expect(await h.db.select().from(node)).toHaveLength(1);
        const rows = await h.db.select().from(nodeConnectionSession);
        expect(rows).toHaveLength(1);
        const row = firstRow(rows);
        expect(row.sessionId).toBe(opened.sessionId);
        expect(row.endpointUrl).toBe('wss://198.51.100.7:51233');
        expect(row.closedAt).toBeNull();
        expect(row.closeReason).toBeNull();
        expect(row.closeCode).toBeNull();
    });

    it('a second open session for the same node violates the one-open partial unique index', async () => {
        await nodeConnectionSessions.openNodeConnectionSession(h.db, start());
        await expectRejectsWithCode(
            nodeConnectionSessions.insertNodeConnectionSession(h.db, {
                nodePublicKey: 'NS1',
                endpointUrl: 'wss://198.51.100.8:51233',
                openedAt: t('02'),
            }),
            '23505',
        );
    });

    it('closeNodeConnectionSession sets closed_at, reason, and code, and a repeat close is a no-op', async () => {
        const opened = await nodeConnectionSessions.openNodeConnectionSession(h.db, start());
        await nodeConnectionSessions.closeNodeConnectionSession(h.db, {
            sessionId: opened.sessionId,
            closedAt: t('05'),
            reason: 'close',
            closeCode: 1006,
        });
        await nodeConnectionSessions.closeNodeConnectionSession(h.db, {
            sessionId: opened.sessionId,
            closedAt: t('09'),
            reason: 'error',
            closeCode: null,
        });

        const row = firstRow(await h.db.select().from(nodeConnectionSession));
        expect(row.closedAt?.toISOString()).toBe('2026-05-01T00:00:05.000Z');
        expect(row.closeReason).toBe('close');
        expect(row.closeCode).toBe(1006);
    });

    it('records an observer-detected network mismatch close reason', async () => {
        const opened = await nodeConnectionSessions.openNodeConnectionSession(h.db, start());
        await nodeConnectionSessions.closeNodeConnectionSession(h.db, {
            sessionId: opened.sessionId,
            closedAt: t('05'),
            reason: 'network_mismatch',
            closeCode: null,
        });

        expect(firstRow(await h.db.select().from(nodeConnectionSession)).closeReason).toBe('network_mismatch');
    });

    it('closeOpenNodeConnectionSessions closes every open session and returns the count', async () => {
        await nodeConnectionSessions.openNodeConnectionSession(h.db, start());
        await nodeConnectionSessions.openNodeConnectionSession(h.db, start({ nodePublicKey: 'NS2' as never }));

        const closed = await nodeConnectionSessions.closeOpenNodeConnectionSessions(h.db, {
            closedAt: t('30'),
            reason: 'observer_restart',
        });

        expect(closed).toBe(2);
        const rows = await h.db.select().from(nodeConnectionSession);
        expect(rows.every((r) => r.closeReason === 'observer_restart')).toBe(true);
        expect(
            await nodeConnectionSessions.closeOpenNodeConnectionSessions(h.db, {
                closedAt: t('31'),
                reason: 'observer_restart',
            }),
        ).toBe(0);
    });

    it('the interval-order check rejects closed_at before opened_at', async () => {
        const opened = await nodeConnectionSessions.openNodeConnectionSession(h.db, start({ openedAt: t('10') }));
        await expectRejectsWithCode(
            nodeConnectionSessions.closeNodeConnectionSession(h.db, {
                sessionId: opened.sessionId,
                closedAt: t('05'),
                reason: 'close',
                closeCode: null,
            }),
            '23514',
        );
    });

    it('the close-lifecycle check rejects half-closed and half-open rows', async () => {
        await nodeIdentities.insertNodeIdentities(h.db, [{ publicKey: 'NS1', firstSeen: t('00') }]);
        const base = { nodePublicKey: 'NS1', endpointUrl: 'wss://198.51.100.7:51233', openedAt: t('01') };

        // Closed without a reason.
        await expectRejectsWithCode(h.db.insert(nodeConnectionSession).values({ ...base, closedAt: t('02') }), '23514');
        // Open with a reason.
        await expectRejectsWithCode(
            h.db.insert(nodeConnectionSession).values({ ...base, closeReason: 'close' }),
            '23514',
        );
        // Open with a close code.
        await expectRejectsWithCode(h.db.insert(nodeConnectionSession).values({ ...base, closeCode: 1000 }), '23514');
    });

    it('openNodeConnectionSession supersedes a stale open row and returns its id', async () => {
        const stale = await nodeConnectionSessions.openNodeConnectionSession(h.db, start({ openedAt: t('01') }));
        const reopened = await nodeConnectionSessions.openNodeConnectionSession(
            h.db,
            start({ openedAt: t('20'), endpointUrl: 'wss://198.51.100.9:443' }),
        );

        expect(reopened.supersededSessionId).toBe(stale.sessionId);
        const rows = await h.db.select().from(nodeConnectionSession).orderBy(nodeConnectionSession.openedAt);
        expect(rows).toHaveLength(2);
        expect(rows[0]?.closeReason).toBe('superseded');
        expect(rows[0]?.closedAt?.toISOString()).toBe('2026-05-01T00:00:20.000Z');
        expect(rows[1]?.closedAt).toBeNull();
        expect(rows[1]?.endpointUrl).toBe('wss://198.51.100.9:443');
    });
});
