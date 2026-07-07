import { describe, it, expect } from '@jest/globals';
import type { Pool } from 'pg';
import { createDb, type Db } from '../src/db.ts';

// The drizzle handle owns the pg Pool; reach it through the documented $client accessor to drive the
// pool's 'error' event. The Db type does not surface $client, so narrow through unknown.
function poolOf(db: Db): Pool {
    return (db as unknown as { readonly $client: Pool }).$client;
}

// A pool never dials until a query runs, so these wiring tests need no live database (and no Docker):
// they drive the pg Pool's 'error' event, which is how an idle-client failure surfaces asynchronously.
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
            // The internal wrapper listener is always attached, so emitting 'error' is a no-op instead
            // of the unhandled-'error' throw an unlistened EventEmitter would raise.
            expect(() => poolOf(db).emit('error', new Error('ignored'))).not.toThrow();
        } finally {
            await close();
        }
    });
});
