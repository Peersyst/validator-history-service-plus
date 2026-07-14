import { MILLIS_PER_HOUR } from './rollup-geometry.ts';

// Hourly partition geometry for node_probe (partitioned by observed_at, wall clock). Twin of
// validation-partitioning.ts, but time-based. The hour size is a fixed constant, not runtime config: partition
// bounds align to whole UTC hours, so changing it against a live database would produce bounds that
// overlap existing partitions and break partition creation.

/** Complete hourly partitions kept beyond the hot window before older ones are dropped (the 2x buffer). */
export const PROBE_RAW_BUFFER_PARTITIONS = 2;

/** Aligned start (UTC hour floor) of the partition containing an observation. */
export function probePartitionStart(observedAt: Date): Date {
    return new Date(Math.floor(observedAt.getTime() / MILLIS_PER_HOUR) * MILLIS_PER_HOUR);
}

/** Exclusive upper bound (next hour) of the partition that starts at an aligned hour. */
export function probePartitionEnd(hourStart: Date): Date {
    return new Date(hourStart.getTime() + MILLIS_PER_HOUR);
}

/** Table name of the partition whose range starts at an aligned UTC hour, e.g. `node_probe_p2026070713`. */
export function probePartitionName(hourStart: Date): string {
    const iso = hourStart.toISOString(); // YYYY-MM-DDTHH:...Z (always UTC)
    const stamp = `${iso.slice(0, 4)}${iso.slice(5, 7)}${iso.slice(8, 10)}${iso.slice(11, 13)}`;
    return `node_probe_p${stamp}`;
}

/**
 * Create-table statement for the partition whose range starts at an aligned UTC hour.
 *
 * Partition bounds must be constant expressions, so the aligned ISO timestamps are inlined rather than
 * bound as parameters. Both are safe: `hourStart` is an hour-floored instant and `name` is derived from
 * it, never from wire data.
 */
export function probePartitionDdl(hourStart: Date): string {
    const name = probePartitionName(hourStart);
    const from = hourStart.toISOString();
    const to = probePartitionEnd(hourStart).toISOString();
    return `create table if not exists public."${name}" partition of public."node_probe" for values from ('${from}') to ('${to}')`;
}

/**
 * Oldest probe hour still open to writes. Hours before this boundary are complete and may be rolled up,
 * so normal persistence rejects observations targeting them. Flooring preserves the whole first observer
 * hour, including a partial startup hour such as 10:29 through 11:00.
 */
export function probeWritableLowerBound(now: Date, hotWindowMs: number): Date {
    return probePartitionStart(new Date(now.getTime() - hotWindowMs));
}

/**
 * Oldest retained raw probe hour. The complete partitions between this boundary and the writable boundary
 * are immutable rollup buffers: compaction may rebuild them, but normal persistence cannot add rows. Keeping
 * this drop boundary behind the writable boundary prevents an in-flight writer from targeting a partition
 * that can be dropped by a compaction run whose clock has crossed into the next hour.
 */
export function retainedRawLowerBound(now: Date, hotWindowMs: number): Date {
    const writableLowerBound = probeWritableLowerBound(now, hotWindowMs);
    return new Date(writableLowerBound.getTime() - PROBE_RAW_BUFFER_PARTITIONS * MILLIS_PER_HOUR);
}
