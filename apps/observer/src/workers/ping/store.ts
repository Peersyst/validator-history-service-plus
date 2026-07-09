import type { NodePublicKey, Result } from '@vhs-plus/domain';
import type { ObserverStoreError } from '@vhs-plus/postgres';

/**
 * Tagged probe-store failure surfaced by the probe supervisor. The tag is narrowed to the store's own
 * error union (type-only, in the allowed dependency direction) so a tag rename in packages/postgres
 * fails compilation at the worker boundary instead of silently misrouting the diagnostic.
 */
export type ProbeStoreError = Error & { readonly _tag: ObserverStoreError['_tag'] };

/**
 * The store surface the probe supervisor reads: recently-seen direct node endpoints to dial. The
 * `recencyCutoff` is computed in the supervisor from injected `now` and `targetRecencyMs`, matching the
 * resolved facade signature so a dead node cannot keep a probe connection alive forever.
 */
export interface ProbeStore {
    loadProbeTargets(args: { readonly recencyCutoff: Date }): Promise<
        Result<readonly { readonly nodePublicKey: NodePublicKey; readonly ip: string; readonly port: number }[], ProbeStoreError>
    >;
}
