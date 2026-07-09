// Validation partition geometry. The size is a fixed constant, not runtime config: partition
// bounds are aligned to multiples of this value, so changing it against a live database would
// produce new bounds that overlap existing partitions and break partition creation.
export const VALIDATION_PARTITION_LEDGERS = 512;

/** Aligned start of the partition range containing a ledger index. */
export function validationPartitionStart(ledgerIndex: number): number {
    return Math.floor(ledgerIndex / VALIDATION_PARTITION_LEDGERS) * VALIDATION_PARTITION_LEDGERS;
}

/** Table name of the validation partition whose range starts at an aligned ledger index. */
export function validationPartitionName(startLedger: number): string {
    return `validation_p${startLedger}`;
}

/** Exclusive upper bound of the partition range that starts at an aligned ledger index. */
export function validationPartitionEnd(startLedger: number): number {
    return startLedger + VALIDATION_PARTITION_LEDGERS;
}

/**
 * Create-table statement for the validation partition whose range starts at an aligned ledger index.
 *
 * Partition bounds must be constant expressions, so the aligned integers are inlined rather than bound
 * as parameters. Both are safe: startLedger is an aligned multiple from a {@link Math.floor} product and
 * name is derived from it, never from wire data.
 */
export function validationPartitionDdl(startLedger: number): string {
    const name = validationPartitionName(startLedger);
    const end = validationPartitionEnd(startLedger);
    return `create table if not exists public."${name}" partition of public."validation" for values from (${startLedger}) to (${end})`;
}
