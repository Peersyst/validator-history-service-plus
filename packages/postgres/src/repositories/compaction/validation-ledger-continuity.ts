import { Result, parseLedgerIndex, type LedgerIndex } from '@vhs-plus/domain';
import { and, gte, lt, min, sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { ledgerBranch, validation } from '../../schema/index.ts';
import { validationPartitionEnd } from '../../validation-partitioning.ts';

type ValidationLedgerContinuity =
    | { readonly kind: 'complete' }
    | { readonly kind: 'unanchored' }
    | {
          readonly kind: 'missing';
          readonly total: number;
          readonly indexes: readonly LedgerIndex[];
      };

const MAX_REPORTED_MISSING_LEDGER_INDEXES = 100;

/**
 * Find exact corroborated-ledger gaps from the first observed fact in the oldest complete partition to
 * the active partition boundary. The caller holds SHARE locks on every external evidence table so this
 * result remains consistent with later rollup reads while the validation advisory lock fences raw writers.
 */
export async function checkValidationLedgerContinuity(
    db: Db,
    oldestPresentStart: number,
    activeStart: number,
): Promise<ValidationLedgerContinuity> {
    const oldestPresentEnd = validationPartitionEnd(oldestPresentStart);
    const [validationAnchor] = await db
        .select({ value: min(validation.ledgerIndex) })
        .from(validation)
        .where(and(gte(validation.ledgerIndex, oldestPresentStart), lt(validation.ledgerIndex, oldestPresentEnd)));
    const [ledgerAnchor] = await db
        .select({ value: min(ledgerBranch.ledgerIndex) })
        .from(ledgerBranch)
        .where(and(gte(ledgerBranch.ledgerIndex, oldestPresentStart), lt(ledgerBranch.ledgerIndex, oldestPresentEnd)));
    const anchors = [validationAnchor?.value, ledgerAnchor?.value].flatMap((value) =>
        value === null || value === undefined ? [] : [value],
    );
    if (anchors.length === 0) {
        return { kind: 'unanchored' };
    }
    const lowerLedgerIndex = Math.min(...anchors);
    const res = await db.execute(sql`
        with corroborated as (
            select ledger_index
            from public.ledger_branch
            where ledger_index >= ${lowerLedgerIndex}
                and ledger_index < ${activeStart}
            group by ledger_index
        ), boundaries as (
            select ledger_index
            from corroborated
            union all
            select ${activeStart}::bigint
        ), candidate_gaps as (
            select
                lag(ledger_index, 1, ${lowerLedgerIndex - 1}::bigint)
                    over (order by ledger_index) + 1 as gap_start,
                ledger_index - 1 as gap_end
            from boundaries
        ), gaps as (
            select gap_start, gap_end
            from candidate_gaps
            where gap_start <= gap_end
        )
        select
            gap_start::float8 as gap_start,
            gap_end::float8 as gap_end,
            sum(gap_end - gap_start + 1) over ()::float8 as total
        from gaps
        order by gap_start
        limit ${MAX_REPORTED_MISSING_LEDGER_INDEXES}
    `);
    if (res.rows.length === 0) {
        return { kind: 'complete' };
    }

    const indexes: LedgerIndex[] = [];
    let total: number | null = null;
    for (const row of res.rows) {
        if (
            typeof row !== 'object' ||
            row === null ||
            !('gap_start' in row) ||
            !('gap_end' in row) ||
            !('total' in row)
        ) {
            throw new Error('corroborated ledger gap-range query returned an invalid row');
        }
        const gapStartResult = parseLedgerIndex(row.gap_start);
        const gapEndResult = parseLedgerIndex(row.gap_end);
        if (Result.isError(gapStartResult) || Result.isError(gapEndResult)) {
            throw new Error('corroborated ledger gap-range query returned an invalid range');
        }
        if (gapEndResult.value < gapStartResult.value) {
            throw new Error('corroborated ledger gap-range query returned a reversed range');
        }
        if (typeof row.total !== 'number' || !Number.isSafeInteger(row.total) || row.total <= 0) {
            throw new Error('corroborated ledger gap-range query returned an invalid total');
        }
        if (total !== null && total !== row.total) {
            throw new Error('corroborated ledger gap-range query returned inconsistent totals');
        }
        total = row.total;
        for (
            let ledgerIndexNumber: number = gapStartResult.value;
            ledgerIndexNumber <= gapEndResult.value && indexes.length < MAX_REPORTED_MISSING_LEDGER_INDEXES;
            ledgerIndexNumber += 1
        ) {
            const ledgerIndexResult = parseLedgerIndex(ledgerIndexNumber);
            if (Result.isError(ledgerIndexResult)) {
                throw new Error('corroborated ledger gap range contained an invalid ledger index');
            }
            indexes.push(ledgerIndexResult.value);
        }
    }
    if (total === null) {
        throw new Error('corroborated ledger gap-range query returned rows without a total');
    }
    return { kind: 'missing', total, indexes };
}
