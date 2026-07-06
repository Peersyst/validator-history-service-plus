/**
 * How the observer came to know a value about a node. `direct` is true when the value was read from
 * the node's own `/crawl` (first-hand) and false when it was only advertised by a lister
 * (second-hand).
 */
export interface ObservationProvenance {
    readonly direct: boolean;
}

/**
 * Decide whether an incoming observation should replace the value currently remembered for a node.
 * A direct observation is authoritative and a listing is hearsay, so a listing must never downgrade
 * a directly observed value. With no current value yet any observation wins, and within equal
 * provenance the newer sighting (processed later) replaces the older one.
 */
export function observationProvenanceReplaces(
    current: ObservationProvenance | undefined,
    incoming: ObservationProvenance,
): boolean {
    return incoming.direct || current === undefined || !current.direct;
}

/**
 * Endpoint entry point for the shared provenance rule. Both the crawl candidate set and the registry
 * merge call this one name so the candidate set cannot flap between them. Endpoints always carry a
 * currently remembered value when they are compared, so `current` is required here.
 */
export function endpointObservationReplaces(current: ObservationProvenance, incoming: ObservationProvenance): boolean {
    return observationProvenanceReplaces(current, incoming);
}
