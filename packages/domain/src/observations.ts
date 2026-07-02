import type { LedgerHash } from './values/ledger-hash.ts';
import type { LedgerIndex } from './values/ledger-index.ts';
import type { NodeConnectionSessionId } from './values/node-connection-session-id.ts';
import type { NodePublicKey } from './values/node-public-key.ts';
import type { ValidatorPublicKey } from './values/validator-public-key.ts';

export type ValidationStatus = 'full' | 'partial';

/** One observed ledger close. `forkDetected` flags that a conflicting hash was seen for this index. */
export interface LedgerClose {
    readonly ledgerIndex: LedgerIndex;
    readonly closeTime: Date;
    readonly ledgerHash: LedgerHash;
    readonly txnCount: number;
    readonly forkDetected?: boolean;
}

/** One validation the observer saw a validator publish for a ledger. `full` carries a signing time. `partial` may not. */
export interface ValidationObservation {
    readonly validatorMasterKey: ValidatorPublicKey;
    readonly ledgerIndex: LedgerIndex;
    readonly ledgerHash: LedgerHash;
    readonly status: ValidationStatus;
    readonly signingTime?: Date | null;
    readonly arrivalTime: Date;
}

/**
 * One node discovered in a crawl. `observedAt` is the per-node fetch time and also the anchor's
 * first-seen candidate. `direct` is true when the node was reached by its own `/crawl` (it reports
 * its own server block) and false for a listed-only peer (second-hand, carries only what the lister
 * advertised). The node-coverage write path derives `node_version`, `node_state`, and `node_coverage`
 * writes from this, and `direct` drives the second-hand guard on the coverage path.
 */
export interface NodeObservation {
    readonly publicKey: NodePublicKey;
    readonly observedAt: Date;
    readonly direct: boolean;
    readonly serverState?: string | null;
    readonly version?: string | null;
    readonly oldestLedger?: number | null;
    readonly newestLedger?: number | null;
    readonly ledgerRanges?: number | null;
    readonly ledgerCount?: number | null;
}

/**
 * One observed node software version, queued as a `node_version` changelog fact after a write path
 * has decided the version actually changed (see {@link firstObservationOrChanged}), so `observedAt` stamps
 * the change time (`changed_at`).
 */
export interface NodeVersionObservation {
    readonly nodePublicKey: NodePublicKey;
    readonly observedAt: Date;
    readonly version: string;
}

/** One observed node `server_state`. Listed-only observations have version, not state. */
export interface NodeStateObservation {
    readonly nodePublicKey: NodePublicKey;
    readonly observedAt: Date;
    readonly serverState: string;
}

/**
 * One node's ledger coverage at one crawl. Unlike the changelogs this is not a queued fact: it goes
 * through the store facade, which reads the node's current coverage row and updates it in place or
 * opens a new prune epoch (see {@link decideNodeCoverage}). `direct` lets the store keep a stale
 * lister from opening a false prune epoch. Coverage fields are null when the source did not report
 * `complete_ledgers`.
 */
export interface NodeCoverageObservation {
    readonly nodePublicKey: NodePublicKey;
    readonly observedAt: Date;
    readonly direct: boolean;
    readonly oldestLedger: number | null;
    readonly newestLedger: number | null;
    readonly ledgerRanges: number | null;
    readonly ledgerCount: number | null;
}

/**
 * One manifest the observer saw on the `manifests` stream, queued as a `manifest` changelog fact.
 * A revocation manifest (`seq = 0xFFFFFFFF` on the wire) carries no signing key and sets `revoked`.
 */
export interface ManifestObservation {
    readonly masterKey: ValidatorPublicKey;
    readonly seq: number;
    readonly observedAt: Date;
    readonly signingKey: ValidatorPublicKey | null;
    readonly domain: string | null;
    readonly revoked: boolean;
}

/**
 * One observer heartbeat sample: connected node count from the stream supervisor's active map and
 * per-stream last-message freshness. Zero connected nodes with null stream timestamps distinguishes
 * observer-up-no-streams from observer-down.
 */
export interface ObserverStatusObservation {
    readonly observedAt: Date;
    readonly connectedNodes: number | null;
    readonly ledgerStreamLastMsg: Date | null;
    readonly validationsStreamLastMsg: Date | null;
    readonly manifestsStreamLastMsg: Date | null;
    readonly version: string | null;
}

/**
 * Fixed observer-owned close reasons for a node connection session. The raw WebSocket close code
 * stays a separate nullable diagnostic and never gates behavior.
 */
export type NodeConnectionCloseReason =
    | 'close'
    | 'error'
    | 'observer_shutdown'
    | 'observer_restart'
    | 'subscribe_failed'
    | 'superseded';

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
    readonly closeCode?: number | null;
}

/**
 * Keep one identity per key, choosing the row with the earliest firstSeen. That a key's anchor time
 * is its earliest observation is a domain rule, not a write-path detail, so it lives here.
 */
export function keepEarliestFirstSeenByKey<I extends { readonly firstSeen: Date }>(
    identities: readonly I[],
    key: (identity: I) => string,
): readonly I[] {
    const earliest = new Map<string, I>();

    for (const identity of identities) {
        const k = key(identity);
        const existing = earliest.get(k);
        if (existing === undefined || identity.firstSeen < existing.firstSeen) {
            earliest.set(k, identity);
        }
    }

    return Array.from(earliest.values());
}
