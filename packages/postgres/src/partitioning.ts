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
