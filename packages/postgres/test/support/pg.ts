import { execSync } from 'node:child_process';
import { cpSync, mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect } from '@jest/globals';
import { sql } from 'drizzle-orm';
import { migrate } from 'drizzle-orm/node-postgres/migrator';
import { PostgreSqlContainer } from '@testcontainers/postgresql';
import { createDb, type Db } from '../../src/db.ts';
import { validationPartitionDdl, validationPartitionStart } from '../../src/validation-partitioning.ts';
import { probePartitionDdl, probePartitionStart } from '../../src/probe-partitioning.ts';

const migrationsFolder = fileURLToPath(new URL('../../migrations', import.meta.url));

export async function applyTestMigrations(db: Db, throughMigrationIndex?: number): Promise<void> {
    if (throughMigrationIndex === undefined) {
        await migrate(db, { migrationsFolder });
        return;
    }

    const temporaryMigrationsFolder = mkdtempSync(join(tmpdir(), 'vhs-plus-test-migrations-'));
    try {
        const journal = JSON.parse(readFileSync(join(migrationsFolder, 'meta/_journal.json'), 'utf8')) as {
            readonly version: string;
            readonly dialect: string;
            readonly entries: ReadonlyArray<{ readonly idx: number; readonly tag: string }>;
        };
        const entries = journal.entries.filter((entry) => entry.idx <= throughMigrationIndex);
        mkdirSync(join(temporaryMigrationsFolder, 'meta'));
        writeFileSync(join(temporaryMigrationsFolder, 'meta/_journal.json'), JSON.stringify({ ...journal, entries }));
        for (const entry of entries) {
            cpSync(join(migrationsFolder, `${entry.tag}.sql`), join(temporaryMigrationsFolder, `${entry.tag}.sql`));
        }
        await migrate(db, { migrationsFolder: temporaryMigrationsFolder });
    } finally {
        rmSync(temporaryMigrationsFolder, { recursive: true, force: true });
    }
}

export function dockerAvailable(): boolean {
    try {
        execSync('docker info', { stdio: 'ignore' });
        return true;
    } catch {
        return false;
    }
}

// Run DB tests when Docker is present. REQUIRE_DB_TESTS=1 (set in CI) keeps the
// suite enabled even without Docker, so beforeAll fails loudly instead of skipping.
// Explicit callable type: jest's inferred `describe`/`describe.skip` common type is an
// unexported internal that cannot be named in this package's emitted declarations.
type DescribeDb = (name: string, fn: () => void) => void;
export const describeDb: DescribeDb =
    process.env.REQUIRE_DB_TESTS === '1' || dockerAvailable() ? describe : describe.skip;

export interface TestDb {
    db: Db;
    connectionString: string;
    stop: () => Promise<void>;
}

export function deferred(): { readonly promise: Promise<void>; readonly resolve: () => void } {
    let resolve!: () => void;
    const promise = new Promise<void>((done) => {
        resolve = done;
    });
    return { promise, resolve };
}

export async function waitForConcurrentLockWait(db: Db): Promise<void> {
    for (let attempt = 0; attempt < 100; attempt += 1) {
        const result = await db.execute(sql`
            select exists (
                select 1
                from pg_stat_activity
                where pid <> pg_backend_pid()
                    and state = 'active'
                    and wait_event_type = 'Lock'
            ) as blocked
        `);
        if (result.rows[0]?.blocked === true) return;
        await new Promise((resolve) => setTimeout(resolve, 10));
    }
    throw new Error('timed out waiting for a concurrent database lock');
}

export async function startTestDb(opts: { readonly applyMigrations?: boolean } = {}): Promise<TestDb> {
    const container = await new PostgreSqlContainer('postgres:16-alpine').start();
    const connectionString = container.getConnectionUri();
    try {
        if (opts.applyMigrations !== false) {
            const migration = createDb(connectionString, { purpose: 'migration' });
            try {
                await applyTestMigrations(migration.db);
            } finally {
                await migration.close();
            }
        }

        const runtime = createDb(connectionString, {
            purpose: opts.applyMigrations === false ? 'migration' : 'runtime',
        });
        return {
            db: runtime.db,
            connectionString,
            stop: async () => {
                try {
                    await runtime.close();
                } finally {
                    await container.stop();
                }
            },
        };
    } catch (error) {
        await container.stop();
        throw error;
    }
}

// Assert a query rejects with a specific Postgres SQLSTATE (23503 FK, 23505 unique, 23514 check),
// reading the code from the error or its cause so it holds regardless of driver error wrapping.
export async function expectRejectsWithCode(promise: Promise<unknown>, code: string): Promise<void> {
    let caught: unknown;
    try {
        await promise;
    } catch (err) {
        caught = err;
    }
    expect(caught).toBeDefined();
    const e = caught as { code?: string; cause?: { code?: string } };
    expect(e.code ?? e.cause?.code).toBe(code);
}

// Read the first row, asserting the query returned at least one. Keeps assertions honest under
// noUncheckedIndexedAccess without scattering non-null assertions through the suite.
export function firstRow<T>(rows: readonly T[]): T {
    const [row] = rows;
    if (row === undefined) {
        throw new Error('expected at least one row');
    }
    return row;
}

// Create the validation range partition covering a ledger index. Tests that insert into the
// partitioned validation table directly (bypassing insertValidations, which creates partitions
// lazily) need the covering partition to exist first, or tuple routing rejects the row.
export async function ensureValidationPartition(db: Db, ledgerIndex: number): Promise<void> {
    const start = validationPartitionStart(ledgerIndex);
    await db.execute(sql.raw(validationPartitionDdl(start)));
}

/** Drop every runtime-created validation partition so raw-floor tests start from a clean layout. */
export async function dropAllValidationPartitions(db: Db): Promise<void> {
    const res = await db.execute(sql`
        select c.relname as name
        from pg_inherits i
        join pg_class c on c.oid = i.inhrelid
        join pg_class p on p.oid = i.inhparent
        join pg_namespace n on n.oid = p.relnamespace
        where n.nspname = 'public' and p.relname = 'validation'
    `);
    const partitions = res.rows.map((row) => {
        if (typeof row !== 'object' || row === null || !('name' in row) || typeof row.name !== 'string') {
            throw new Error('validation partition catalog query returned an invalid row');
        }
        return sql`${sql.identifier('public')}.${sql.identifier(row.name)}`;
    });
    if (partitions.length > 0) {
        await db.execute(sql`drop table ${sql.join(partitions, sql`, `)}`);
    }
}

// Create the node_probe hourly partition covering an instant. Tests that insert into node_probe
// directly (bypassing recordNodeProbes, which creates partitions lazily) need it to exist first, or
// tuple routing rejects the row.
export async function ensureProbePartition(db: Db, observedAt: Date): Promise<void> {
    await db.execute(sql.raw(probePartitionDdl(probePartitionStart(observedAt))));
}

// Every physical table in foreign-key-safe order: each referencing table is truncated before the table
// it references, so the reset holds even without CASCADE. The rare-history tables (node_prune_event,
// node_endpoint_change) and the vote set entry table (amendment_vote_entry) are included alongside their
// parents. TRUNCATE on the partitioned parents (validation, node_probe) empties every child partition.
export async function truncateAll(db: Db): Promise<void> {
    await db.execute(sql`TRUNCATE TABLE
        validation_partition_rollup_hourly, validation_rollup_hourly, validation_rollup_daily,
        node_probe_rollup_hourly, node_probe_rollup_daily,
        validation, validator_status, ledger_fork_validation,
        amendment_vote_entry, amendment_vote, amendment_status, amendment,
        node_geo, node_version, node_state, node_coverage, node_prune_event,
        node_peer_listing, node_connection_session, stream_network_mismatch, node_probe,
        node_endpoint_change, node_endpoint,
        unl_list_entry, unl_list, publisher_manifest, publisher,
        negative_unl, manifest_first_relay, manifest, validator, node,
        ledger_branch, observer_status, crawl_run, collector_event,
        validation_retention_state
        RESTART IDENTITY CASCADE`);
}

// Drop every lazily-created node_probe range partition, mirroring how validation partitions are reset.
// truncateAll empties partition data but leaves the child tables in place. Probe partition/compaction
// tests need a clean layout (zero partitions) so counts do not carry across cases.
export async function dropAllProbePartitions(db: Db): Promise<void> {
    const res = await db.execute(sql`
        select c.relname as name
        from pg_inherits i
        join pg_class c on c.oid = i.inhrelid
        join pg_class p on p.oid = i.inhparent
        join pg_namespace n on n.oid = p.relnamespace
        where n.nspname = 'public' and p.relname = 'node_probe'
    `);
    for (const row of res.rows) {
        if (typeof row !== 'object' || row === null || !('name' in row) || typeof row.name !== 'string') {
            throw new Error('node probe partition catalog query returned an invalid row');
        }
        await db.execute(sql`drop table ${sql.identifier('public')}.${sql.identifier(row.name)}`);
    }
}
