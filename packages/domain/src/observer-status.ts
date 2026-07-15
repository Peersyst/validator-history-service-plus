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
