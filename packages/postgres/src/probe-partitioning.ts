// Hourly partition geometry for node_probe (partitioned by observed_at, wall clock). Twin of
// partitioning.ts, but time-based. The hour size is a fixed constant, not runtime config: partition
// bounds align to whole UTC hours, so changing it against a live database would produce bounds that
// overlap existing partitions and break partition creation.
const MILLIS_PER_HOUR = 3_600_000;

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
 * The ONE source of the retained-raw boundary, shared by the late-row admission guard (recordNodeProbes)
 * and the compaction partition drop (runProbeCompaction) so the two can never drift apart: partitions
 * whose start is strictly older than this are droppable, and observations older than this are not
 * admitted. It is `floor_to_hour(now - hotWindowMs)` minus PROBE_RAW_BUFFER_PARTITIONS hours, so the two
 * buffer partitions between the hot edge and this boundary absorb any clock skew between the guard's and
 * the drop's `now` reads.
 */
export function retainedRawLowerBound(now: Date, hotWindowMs: number): Date {
    const hotEdge = probePartitionStart(new Date(now.getTime() - hotWindowMs));
    return new Date(hotEdge.getTime() - PROBE_RAW_BUFFER_PARTITIONS * MILLIS_PER_HOUR);
}
