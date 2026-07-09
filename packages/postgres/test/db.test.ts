import { afterAll, beforeAll, describe, expect, it } from '@jest/globals';
import { sql } from 'drizzle-orm';
import type { Pool } from 'pg';
import {
    assertSupportedPostgresVersion,
    buildPostgresPoolConfig,
    createDb,
    type Db,
} from '../src/db.ts';
import { describeDb, startTestDb, type TestDb } from './support/pg.ts';
import { validationPartitionDdl } from '../src/partitioning.ts';
import { probePartitionDdl } from '../src/probe-partitioning.ts';
import { createPostgresStore } from '../src/store/store.ts';

// The drizzle handle owns the pg Pool; reach it through the documented $client accessor to drive the
// pool's event seam and inspect the final node-postgres options without dialing a database.
function poolOf(db: Db): Pool {
    return (db as unknown as { readonly $client: Pool }).$client;
}

const IDLE_CONNECTION = 'postgresql://user:pass@127.0.0.1:1/never_connects';

describe('createDb pool error wiring', () => {
    it('invokes onPoolError with the error the pool emits', async () => {
        const captured: Error[] = [];
        const { db, close } = createDb(IDLE_CONNECTION, { onPoolError: (error) => captured.push(error) });
        try {
            const boom = new Error('idle client terminated');
            poolOf(db).emit('error', boom);
            expect(captured).toEqual([boom]);
        } finally {
            await close();
        }
    });

    it('swallows a pool error when no onPoolError handler is registered', async () => {
        const { db, close } = createDb(IDLE_CONNECTION);
        try {
            expect(() => poolOf(db).emit('error', new Error('ignored'))).not.toThrow();
        } finally {
            await close();
        }
    });
});

describe('Postgres connection policy', () => {
    it('builds explicit bounded defaults and fixes the startup search path', () => {
        expect(buildPostgresPoolConfig('postgres://example.test/db')).toEqual({
            connectionString: 'postgres://example.test/db',
            max: 10,
            idleTimeoutMillis: 10_000,
            connectionTimeoutMillis: 5_000,
            query_timeout: 30_000,
            statement_timeout: 30_000,
            idle_in_transaction_session_timeout: 30_000,
            maxLifetimeSeconds: 300,
            options: '-c search_path=pg_catalog,public',
            ssl: false,
        });
    });

    it('uses the public-first search path only for the migration-purpose connection', () => {
        expect(buildPostgresPoolConfig('postgres://example.test/db', { purpose: 'migration' }).options).toBe(
            '-c search_path=public,pg_catalog',
        );
    });

    it('schema-qualifies runtime-created validation and probe partitions', () => {
        expect(validationPartitionDdl(512)).toContain(
            'create table if not exists public."validation_p512" partition of public."validation"',
        );
        expect(probePartitionDdl(new Date('2026-07-10T12:00:00.000Z'))).toContain(
            'create table if not exists public."node_probe_p2026071012" partition of public."node_probe"',
        );
    });

    it('maps require and verify-full to their intended TLS verification policy', () => {
        expect(
            buildPostgresPoolConfig('postgres://example.test/db', {
                ssl: { mode: 'require' },
            }).ssl,
        ).toEqual({ rejectUnauthorized: false });
        expect(
            buildPostgresPoolConfig('postgres://example.test/db', {
                ssl: { mode: 'verify-full', ca: 'test-ca' },
            }).ssl,
        ).toEqual({ rejectUnauthorized: true, ca: 'test-ca' });
    });

    it('does not let connection-string SSL or startup options override explicit policy', async () => {
        const { db, close } = createDb(
            'postgres://example.test/db?sslmode=disable&options=-c%20search_path%3Duntrusted',
            { ssl: { mode: 'verify-full', ca: 'trusted-ca' } },
        );
        try {
            expect(poolOf(db).options.ssl).toEqual({ rejectUnauthorized: true, ca: 'trusted-ca' });
            expect(poolOf(db).options.connectionString).toBe('postgres://example.test/db');
            expect(poolOf(db).options.options).toBe('-c search_path=pg_catalog,public');
        } finally {
            await close();
        }
    });

    it('accepts PostgreSQL 16 and rejects older or malformed server versions safely', () => {
        expect(() => assertSupportedPostgresVersion('160000')).not.toThrow();
        expect(() => assertSupportedPostgresVersion('170002')).not.toThrow();
        expect(() => assertSupportedPostgresVersion('150009')).toThrow('PostgreSQL 16 or newer is required');
        expect(() => assertSupportedPostgresVersion('not-a-version')).toThrow(
            'PostgreSQL server version could not be determined',
        );
    });
});

describeDb('Postgres connection settings', () => {
    let h: TestDb;
    let db: Db;
    let close: () => Promise<void>;

    beforeAll(async () => {
        h = await startTestDb();
        ({ db, close } = createDb(h.connectionString, {
            pool: {
                queryTimeoutMillis: 250,
                idleInTransactionTimeoutMillis: 300,
            },
        }));
    }, 120_000);

    afterAll(async () => {
        await close?.();
        await h?.stop();
    });

    it('applies search path and server-side timeouts on real connections', async () => {
        const result = await db.execute(sql`
            select
                current_setting('search_path') as search_path,
                current_setting('statement_timeout') as statement_timeout,
                current_setting('idle_in_transaction_session_timeout') as idle_in_transaction_session_timeout
        `);

        expect(result.rows[0]).toEqual({
            search_path: 'pg_catalog,public',
            statement_timeout: '250ms',
            idle_in_transaction_session_timeout: '300ms',
        });
    });

    it('cancels a query before a long-running statement can complete', async () => {
        const startedAt = Date.now();

        await expect(db.execute(sql`select pg_sleep(2)`)).rejects.toThrow();
        expect(Date.now() - startedAt).toBeLessThan(1_500);
    });

    it('accepts the real PostgreSQL 16 server during the store startup ping', async () => {
        const store = createPostgresStore(h.connectionString);
        try {
            await expect(store.ping()).resolves.toBeUndefined();
        } finally {
            await store.close();
        }
    });
});
