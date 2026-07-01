import { drizzle, type NodePgDatabase } from 'drizzle-orm/node-postgres';
import pg from 'pg';
import * as schema from './schema/index.ts';

export type Schema = typeof schema;

// Repository helpers accept the plain Drizzle executor so transaction handles can use them too.
export type Db = NodePgDatabase<Schema>;

/** Options for creating a PostgreSQL-backed database handle. */
export interface CreateDbOptions {
    /** Called when the PostgreSQL connection pool emits an asynchronous error. */
    readonly onPoolError?: (error: Error) => void;
}

/** Construct a Drizzle database handle and its pool shutdown function. */
export function createDb(connectionString: string, opts: CreateDbOptions = {}): { db: Db; close: () => Promise<void> } {
    const pool = new pg.Pool({ connectionString });
    pool.on('error', (error) => opts.onPoolError?.(error));
    const db = drizzle(pool, { schema });
    return { db, close: () => pool.end() };
}
