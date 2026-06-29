import { drizzle, type NodePgDatabase } from 'drizzle-orm/node-postgres';
import pg from 'pg';
import * as schema from './schema/index.ts';

export type Schema = typeof schema;

// Repository helpers accept the plain Drizzle executor so transaction handles can use them too.
export type Db = NodePgDatabase<Schema>;

export function createDb(connectionString: string): { db: Db; close: () => Promise<void> } {
    const pool = new pg.Pool({ connectionString });
    const db = drizzle(pool, { schema });
    return { db, close: () => pool.end() };
}
