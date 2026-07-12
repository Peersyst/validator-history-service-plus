import {
    ledgerHashToString,
    ledgerIndexToNumber,
    parseLedgerHash,
    parseLedgerIndex,
    Result,
    type CorroboratedLedgerBranch,
    type LedgerBranchKey,
    type LedgerHash,
} from '@vhs-plus/domain';
import { ledgerParentConflict } from '@vhs-plus/facts';
import { and, desc, eq, isNull, sql, type SQL } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { ledgerBranch } from '../schema/index.ts';
import { recordCollectorEvents } from './ops.ts';

// Row and operation types
//
/** Insert shape for the physical corroborated ledger branch table. */
export type LedgerBranchInsert = typeof ledgerBranch.$inferInsert;

/** One page of branch keys still missing a parent hash, plus the cycle bound and remaining flag. */
export interface LedgerBranchParentPage {
    readonly keys: readonly LedgerBranchKey[];
    /** The fixed high-water key of the cycle: the greatest still-missing key when the cycle opened. */
    readonly highWater: LedgerBranchKey | null;
    /** True when more still-missing keys remain at or below the high-water key inside this cycle. */
    readonly moreInCycle: boolean;
}

/** Outcome of one narrow parent-hash fill against the current stored branch row. */
export type LedgerParentFillOutcome = 'filled' | 'unchanged' | 'conflict' | 'absent';

// Persistence projections
//
/** Persistence projection from a corroborated branch to its immutable branch-history row. */
export function toLedgerBranchRow(branch: CorroboratedLedgerBranch): LedgerBranchInsert {
    return {
        ledgerIndex: ledgerIndexToNumber(branch.ledgerIndex),
        ledgerHash: ledgerHashToString(branch.ledgerHash),
        closeTime: branch.closeTime,
        txnCount: branch.txnCount,
        firstCorroboratedAt: branch.firstCorroboratedAt,
        parentHash: branch.parentHash === null ? null : ledgerHashToString(branch.parentHash),
    };
}

// Write workflows and state transitions
//
/**
 * Retain each independently corroborated ledger branch once. Branch metadata is immutable after the
 * first insert, while replay may move `first_corroborated_at` earlier when older evidence arrives later.
 * Parent hash is fill-once: `coalesce` fills an existing null from an incoming parent and preserves an
 * already-stored parent. Same-parent replay is idempotent, while different non-null evidence records a
 * conflict event in the same transaction. Stream close time and transaction count remain untouched.
 */
export async function recordCorroboratedLedgerBranches(
    db: Db,
    branches: readonly CorroboratedLedgerBranch[],
): Promise<void> {
    const projected = branches.map(toLedgerBranchRow);
    const rows = mergeLedgerBranches(projected);
    if (rows.length === 0) return;
    const parentEvidence = distinctLedgerParentEvidence(projected);

    await db.transaction(async (tx) => {
        const persisted = await tx
            .insert(ledgerBranch)
            .values(rows)
            .onConflictDoUpdate({
                target: [ledgerBranch.ledgerIndex, ledgerBranch.ledgerHash],
                set: {
                    firstCorroboratedAt: sql`least(${ledgerBranch.firstCorroboratedAt}, excluded.first_corroborated_at)`,
                    parentHash: sql`coalesce(${ledgerBranch.parentHash}, excluded.parent_hash)`,
                },
            })
            .returning({
                ledgerIndex: ledgerBranch.ledgerIndex,
                ledgerHash: ledgerBranch.ledgerHash,
                parentHash: ledgerBranch.parentHash,
            });
        const persistedByKey = new Map(
            persisted.map((row) => [ledgerBranchKey(row.ledgerIndex, row.ledgerHash), row.parentHash]),
        );
        const conflicts = parentEvidence.filter((row) => {
            const persistedParent = persistedByKey.get(ledgerBranchKey(row.ledgerIndex, row.ledgerHash));
            return row.parentHash !== null && persistedParent !== null && persistedParent !== row.parentHash;
        });
        await recordCollectorEvents(tx, conflicts.map(ledgerParentConflictFromRow));
    });
}

/**
 * Fill one branch's null `parent_hash` from an exact-hash enrichment response. Fill-once and
 * conflict-safe: a null row takes the parent, an equal parent is an idempotent no-op, and a different
 * non-null parent preserves the first stored parent and records one `ledger_parent_conflict` event
 * instead of last-write-wins. A row that has since left the missing set (deleted) is a no-op.
 */
export async function fillLedgerBranchParentHash(
    db: Db,
    args: { readonly key: LedgerBranchKey; readonly parentHash: LedgerHash; readonly observedAt: Date },
): Promise<LedgerParentFillOutcome> {
    const ledgerIndex = ledgerIndexToNumber(args.key.ledgerIndex);
    const ledgerHash = ledgerHashToString(args.key.ledgerHash);
    const parentHash = ledgerHashToString(args.parentHash);

    return db.transaction(async (tx) => {
        const filled = await tx
            .update(ledgerBranch)
            .set({ parentHash })
            .where(
                and(
                    eq(ledgerBranch.ledgerIndex, ledgerIndex),
                    eq(ledgerBranch.ledgerHash, ledgerHash),
                    isNull(ledgerBranch.parentHash),
                ),
            )
            .returning({ ledgerHash: ledgerBranch.ledgerHash });
        if (filled.length > 0) {
            return 'filled';
        }

        const [existing] = await tx
            .select({ parentHash: ledgerBranch.parentHash })
            .from(ledgerBranch)
            .where(and(eq(ledgerBranch.ledgerIndex, ledgerIndex), eq(ledgerBranch.ledgerHash, ledgerHash)));
        if (existing === undefined) {
            return 'absent';
        }
        if (existing.parentHash === parentHash) {
            return 'unchanged';
        }
        // A second, different parent for the same identity: keep first evidence, make it queryable.
        await recordCollectorEvents(tx, [
            ledgerParentConflict({
                observedAt: args.observedAt,
                ledgerIndex: args.key.ledgerIndex,
                ledgerHash: args.key.ledgerHash,
            }),
        ]);
        return 'conflict';
    });
}

// Public reads
//
/**
 * Read one keyset page of branch keys still missing a parent hash, ordered by the primary key
 * `(ledger_index, ledger_hash)`. The read never uses OFFSET or random order, and never selects above
 * the cycle's high-water key, so ledgers inserted after a cycle opens wait for the next cycle.
 *
 * When `through` is null a new cycle opens: the greatest currently missing key is captured as a fixed
 * high-water mark and the first page selected against the same repeatable-read snapshot. When `through`
 * is present it is kept as the high-water mark and keys strictly greater than `after` and less than or
 * equal to it are returned. A bounded `limit + 1` read reports whether more keys remain inside the
 * fixed cycle while returning no more than `limit` keys.
 */
export async function loadBranchesMissingParentHash(
    db: Db,
    args: { readonly after: LedgerBranchKey | null; readonly through: LedgerBranchKey | null; readonly limit: number },
): Promise<LedgerBranchParentPage> {
    if (args.limit <= 0) {
        return { keys: [], highWater: args.through, moreInCycle: false };
    }

    return db.transaction(
        async (tx) => {
            const highWater = args.through ?? (await loadGreatestMissingParentKey(tx));
            if (highWater === null) {
                return { keys: [], highWater: null, moreInCycle: false };
            }

            const rows = await tx
                .select({ ledgerIndex: ledgerBranch.ledgerIndex, ledgerHash: ledgerBranch.ledgerHash })
                .from(ledgerBranch)
                .where(missingParentWithinCycle(args.after, highWater))
                .orderBy(ledgerBranch.ledgerIndex, ledgerBranch.ledgerHash)
                .limit(args.limit + 1);

            const moreInCycle = rows.length > args.limit;
            const keys = rows.slice(0, args.limit).map(toBranchKey);
            return { keys, highWater, moreInCycle };
        },
        // One snapshot for both the high-water capture and the page read, so a concurrent insert cannot
        // extend the cycle the first page just fixed.
        { isolationLevel: 'repeatable read' },
    );
}

// Private DB helpers
//
async function loadGreatestMissingParentKey(db: Db): Promise<LedgerBranchKey | null> {
    const [row] = await db
        .select({ ledgerIndex: ledgerBranch.ledgerIndex, ledgerHash: ledgerBranch.ledgerHash })
        .from(ledgerBranch)
        .where(isNull(ledgerBranch.parentHash))
        .orderBy(desc(ledgerBranch.ledgerIndex), desc(ledgerBranch.ledgerHash))
        .limit(1);
    return row === undefined ? null : toBranchKey(row);
}

// Private row builders and merge rules
//
function missingParentWithinCycle(after: LedgerBranchKey | null, through: LedgerBranchKey): SQL {
    const upper = sql`(${ledgerBranch.ledgerIndex}, ${ledgerBranch.ledgerHash}) <= (${ledgerIndexToNumber(
        through.ledgerIndex,
    )}, ${ledgerHashToString(through.ledgerHash)})`;
    if (after === null) {
        return sql`${isNull(ledgerBranch.parentHash)} and ${upper}`;
    }
    const lower = sql`(${ledgerBranch.ledgerIndex}, ${ledgerBranch.ledgerHash}) > (${ledgerIndexToNumber(
        after.ledgerIndex,
    )}, ${ledgerHashToString(after.ledgerHash)})`;
    return sql`${isNull(ledgerBranch.parentHash)} and ${lower} and ${upper}`;
}

function toBranchKey(row: { readonly ledgerIndex: number; readonly ledgerHash: string }): LedgerBranchKey {
    const ledgerIndex = parseLedgerIndex(row.ledgerIndex);
    if (Result.isError(ledgerIndex)) {
        throw ledgerIndex.error;
    }
    const ledgerHash = parseLedgerHash(row.ledgerHash);
    if (Result.isError(ledgerHash)) {
        throw ledgerHash.error;
    }
    return { ledgerIndex: ledgerIndex.value, ledgerHash: ledgerHash.value };
}

function ledgerParentConflictFromRow(row: LedgerBranchInsert) {
    const key = toBranchKey(row);
    return ledgerParentConflict({
        observedAt: row.firstCorroboratedAt,
        ledgerIndex: key.ledgerIndex,
        ledgerHash: key.ledgerHash,
    });
}

function ledgerBranchKey(ledgerIndex: number, ledgerHash: string): string {
    return `${ledgerIndex}\0${ledgerHash}`;
}

function distinctLedgerParentEvidence(rows: readonly LedgerBranchInsert[]): LedgerBranchInsert[] {
    const evidence = new Map<string, LedgerBranchInsert>();
    for (const row of rows) {
        if (row.parentHash === null) continue;
        const key = `${ledgerBranchKey(row.ledgerIndex, row.ledgerHash)}\0${row.parentHash}`;
        if (!evidence.has(key)) {
            evidence.set(key, row);
        }
    }
    return [...evidence.values()];
}

function mergeLedgerBranches(rows: readonly LedgerBranchInsert[]): LedgerBranchInsert[] {
    const merged = new Map<string, LedgerBranchInsert>();
    for (const row of rows) {
        const key = ledgerBranchKey(row.ledgerIndex, row.ledgerHash);
        const existing = merged.get(key);
        if (existing === undefined) {
            merged.set(key, row);
            continue;
        }
        merged.set(key, {
            ...existing,
            firstCorroboratedAt:
                row.firstCorroboratedAt < existing.firstCorroboratedAt
                    ? row.firstCorroboratedAt
                    : existing.firstCorroboratedAt,
            // Prefer the first non-null parent in the batch, matching the fill-once DB conflict rule.
            parentHash: existing.parentHash ?? row.parentHash,
        });
    }
    return Array.from(merged.values());
}
