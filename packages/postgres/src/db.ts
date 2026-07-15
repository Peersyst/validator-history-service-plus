import { drizzle, type NodePgDatabase } from 'drizzle-orm/node-postgres';
import pg, { type PoolConfig } from 'pg';
import * as schema from './schema/index.ts';

export type Schema = typeof schema;

// Repository helpers accept the plain Drizzle executor so transaction handles can use them too.
export type Db = NodePgDatabase<Schema>;

export interface PostgresPoolOptions {
    readonly max: number;
    readonly idleTimeoutMillis: number;
    readonly connectionTimeoutMillis: number;
    /** Shared client-side query and PostgreSQL statement deadline. */
    readonly queryTimeoutMillis: number;
    readonly idleInTransactionTimeoutMillis: number;
    readonly maxLifetimeSeconds: number;
}

export type PostgresSslOptions = { readonly mode: 'disable' } | { readonly mode: 'require' };

export const DEFAULT_POSTGRES_POOL_OPTIONS: PostgresPoolOptions = {
    max: 10,
    idleTimeoutMillis: 10_000,
    connectionTimeoutMillis: 5_000,
    queryTimeoutMillis: 30_000,
    idleInTransactionTimeoutMillis: 30_000,
    maxLifetimeSeconds: 300,
};

/** Options for creating a PostgreSQL-backed database handle. */
export interface CreateDbOptions {
    /** Called when the PostgreSQL connection pool emits an asynchronous error. */
    readonly onPoolError?: (error: Error) => void;
    readonly pool?: Partial<PostgresPoolOptions>;
    readonly ssl?: PostgresSslOptions;
    /** Runtime protects built-ins. Migration permits unqualified CREATE statements in public. */
    readonly purpose?: 'runtime' | 'migration';
}

const CONTROLLED_CONNECTION_PARAMETERS = [
    'connect_timeout',
    'idle_in_transaction_session_timeout',
    'options',
    'query_timeout',
    'ssl',
    'sslca',
    'sslcert',
    'sslkey',
    'sslmode',
    'sslnegotiation',
    'sslrootcert',
    'statement_timeout',
    'uselibpqcompat',
] as const;

/** Build the exact node-postgres policy passed to every pooled connection. */
export function buildPostgresPoolConfig(connectionString: string, opts: CreateDbOptions = {}): PoolConfig {
    const pool = { ...DEFAULT_POSTGRES_POOL_OPTIONS, ...opts.pool };
    return {
        connectionString: removeControlledConnectionParameters(connectionString),
        max: pool.max,
        idleTimeoutMillis: pool.idleTimeoutMillis,
        connectionTimeoutMillis: pool.connectionTimeoutMillis,
        query_timeout: pool.queryTimeoutMillis,
        statement_timeout: pool.queryTimeoutMillis,
        idle_in_transaction_session_timeout: pool.idleInTransactionTimeoutMillis,
        maxLifetimeSeconds: pool.maxLifetimeSeconds,
        // A startup parameter applies before the connection enters the pool, without an async
        // connect listener that could race the first checkout.
        options: opts.purpose === 'migration' ? '-c search_path=public,pg_catalog' : '-c search_path=pg_catalog,public',
        ssl: toPgSsl(opts.ssl ?? { mode: 'disable' }),
    };
}

/** Construct a Drizzle database handle and its pool shutdown function. */
export function createDb(connectionString: string, opts: CreateDbOptions = {}): { db: Db; close: () => Promise<void> } {
    const pool = new pg.Pool(buildPostgresPoolConfig(connectionString, opts));
    pool.on('error', (error) => opts.onPoolError?.(error));
    const db = drizzle(pool, { schema });
    return { db, close: () => pool.end() };
}

function toPgSsl(ssl: PostgresSslOptions): PoolConfig['ssl'] {
    return ssl.mode === 'disable' ? false : { rejectUnauthorized: false };
}

function removeControlledConnectionParameters(connectionString: string): string {
    if (connectionString.startsWith('/')) {
        return connectionString;
    }

    let parsed: URL;
    try {
        parsed = new URL(connectionString);
    } catch {
        throw new Error('Invalid PostgreSQL connection string');
    }
    for (const parameter of CONTROLLED_CONNECTION_PARAMETERS) {
        parsed.searchParams.delete(parameter);
    }
    return parsed.toString();
}
