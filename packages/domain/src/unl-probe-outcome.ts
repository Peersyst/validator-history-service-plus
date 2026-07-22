/**
 * Closed cross-layer outcome vocabulary for one started UNL publisher probe branch. One canonical
 * retained fact covers adapter, store, lifecycle, and worker outcomes, so the full vocabulary is
 * owned here and shared by the XRPL fetch adapter, the observer UNL worker, and the facts contract.
 */
export const UnlProbeOutcome = Object.freeze({
    success: 'success',
    http: 'http',
    tls: 'tls',
    dns: 'dns',
    timeout: 'timeout',
    transport: 'transport',
    body: 'body',
    parse: 'parse',
    crypto: 'crypto',
    expiry: 'expiry',
    cancel: 'cancel',
    store: 'store',
    internal: 'internal',
} as const);
export type UnlProbeOutcome = (typeof UnlProbeOutcome)[keyof typeof UnlProbeOutcome];
