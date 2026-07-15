import { sql } from 'drizzle-orm';
import type { Db } from '../db.ts';

export { DAY_BUCKET_SECONDS, HOUR_BUCKET_SECONDS, MILLIS_PER_HOUR } from '../rollup-geometry.ts';

/**
 * Lazily ensure each deduped partition start. A store-lifetime confirmed-name set makes the warm path
 * zero-I/O while the first encounter after startup still probes the live catalog before running DDL.
 */
export async function ensurePartitions(
    db: Db,
    starts: ReadonlySet<number>,
    opts: {
        readonly name: (start: number) => string;
        readonly ddl: (start: number) => string;
        readonly confirmedNames?: Set<string> | undefined;
    },
): Promise<readonly string[]> {
    const confirmed: string[] = [];
    for (const start of starts) {
        const name = opts.name(start);
        if (opts.confirmedNames?.has(name) === true) continue;
        const probe = await db.execute<{ readonly reg: string | null }>(
            sql`select to_regclass(${`public.${name}`}) as reg`,
        );
        const reg = probe.rows[0]?.reg;
        if (reg === undefined || reg === null) {
            await db.execute(sql.raw(opts.ddl(start)));
        }
        confirmed.push(name);
    }
    return confirmed;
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
