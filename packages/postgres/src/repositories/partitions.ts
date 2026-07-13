import { sql } from 'drizzle-orm';
import type { Db } from '../db.ts';

// Rollup grain. Fixed product decisions, never config: mixed-grain rows in one table would make
// history incomparable across time and deployments. Buckets are epoch-floored, which is identical to
// date_trunc over UTC hours and days while staying independent of the session timezone, and it lets a
// smoke test scale the whole clock down by editing these two values. Production values: 3600 and 86400.
export const HOUR_BUCKET_SECONDS = 3600;
export const DAY_BUCKET_SECONDS = 86400;
export const MILLIS_PER_HOUR = HOUR_BUCKET_SECONDS * 1000;

/**
 * Lazy partition creation: probe the live catalog per deduped start, run DDL only when the partition
 * is missing. The {@link https://www.postgresql.org/docs/current/functions-info.html to_regclass}
 * catalog probe is the only cache: nothing is held across calls, so a process restart stays correct.
 * After warm-up this is one probe and zero DDL.
 */
export async function ensurePartitions(
    db: Db,
    starts: ReadonlySet<number>,
    opts: {
        readonly name: (start: number) => string;
        readonly ddl: (start: number) => string;
    },
): Promise<void> {
    for (const start of starts) {
        const probe = await db.execute(sql`select to_regclass(${`public.${opts.name(start)}`}) as reg`);
        const reg = (probe.rows[0] as { reg: string | null } | undefined)?.reg;
        if (reg != null) continue;
        await db.execute(sql.raw(opts.ddl(start)));
    }
}

/**
 * Read the live partition layout of one parent table from the catalog. The aligned start is parsed
 * from the partition bound expression rather than the name, so the layout stays correct even if a name
 * were ever renamed. The read forces UTC so `pg_get_expr` renders a deterministic `+00` offset for
 * timestamp bounds regardless of the session timezone.
 */
export async function loadPartitionLayout<T>(
    db: Db,
    parentTable: string,
    parseStart: (bound: string) => T,
): Promise<ReadonlyArray<{ readonly name: string; readonly start: T }>> {
    return db.transaction(async (tx) => {
        await tx.execute(sql`set local time zone 'UTC'`);
        // Restrict discovery to the public parent: an RDS database may hold a same-named table in
        // another schema whose child partitions follow the same naming pattern. Joining pg_namespace
        // on the parent keeps this scoped to the one parent table we own and partition.
        const res = await tx.execute(
            sql`select c.relname as name, pg_get_expr(c.relpartbound, c.oid) as bound
                from pg_inherits i
                join pg_class c on c.oid = i.inhrelid
                join pg_class p on p.oid = i.inhparent
                join pg_namespace n on n.oid = p.relnamespace
                where n.nspname = 'public' and p.relname = ${parentTable}`,
        );
        const rows = res.rows as unknown as ReadonlyArray<{ name: string; bound: string }>;
        return rows.map((row) => ({ name: row.name, start: parseStart(row.bound) }));
    });
}
