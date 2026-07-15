import type { NodePublicKey, Result } from '@vhs-plus/domain';

/**
 * Probe-store failure surfaced by the probe supervisor. The supervisor only logs and emits a
 * diagnostic for it, never branching on a specific outcome, so a generic Error is all this worker interface needs.
 */
export type ProbeStoreError = Error;

/**
 * The store surface the probe supervisor reads: recently-seen direct node endpoints to dial. The
 * `recencyCutoff` is computed in the supervisor from injected `now` and `targetRecencyMs`, matching the
 * resolved facade signature so a dead node cannot keep a probe connection alive forever.
 */
export interface ProbeStore {
    loadProbeTargets(args: {
        readonly recencyCutoff: Date;
    }): Promise<
        Result<
            readonly { readonly nodePublicKey: NodePublicKey; readonly ip: string; readonly peerPort: number }[],
            ProbeStoreError
        >
    >;
}
