import type { NodeConnectionSessionId } from './values/node-connection-session-id.ts';
import type { NodePublicKey } from './values/node-public-key.ts';

/**
 * Fixed observer-owned close reasons for a node connection session. The raw WebSocket close code
 * stays a separate nullable diagnostic and never gates behavior. `stale` means the observer tore
 * the session down itself because no stream message arrived within the liveness window, which is
 * how a TCP flow that died without a close frame gets recorded. `network_mismatch` means the
 * endpoint omitted network identity during admission, then a stream frame proved it was on another network.
 */
export type NodeConnectionCloseReason =
    | 'close'
    | 'error'
    | 'observer_shutdown'
    | 'observer_restart'
    | 'superseded'
    | 'stale'
    | 'network_mismatch';

/** The open side of one node connection session interval. `endpointUrl` is connection context, not identity. */
export interface NodeConnectionSessionStart {
    readonly nodePublicKey: NodePublicKey;
    readonly endpointUrl: string;
    readonly openedAt: Date;
}

/** The close side of one node connection session interval, addressed by the id the open returned. */
export interface NodeConnectionSessionClose {
    readonly sessionId: NodeConnectionSessionId;
    readonly closedAt: Date;
    readonly reason: NodeConnectionCloseReason;
    readonly closeCode: number | null;
}
