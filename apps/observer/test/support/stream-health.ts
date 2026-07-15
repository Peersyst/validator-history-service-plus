import type { StreamHealth } from '../../src/workers/streams/health.ts';

/**
 * Read the in-memory connected-node count in tests. Production only ever reads the count through the
 * full `observer_status` snapshot, so tests go through the same interface instead of a bespoke accessor.
 * The count is independent of the snapshot's observedAt/version, so fixed placeholders are fine.
 */
export function connectedNodesOf(health: StreamHealth): number | null {
    return health.snapshot({ observedAt: new Date(0), version: '' }).connectedNodes;
}
