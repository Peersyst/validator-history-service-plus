/**
 * How the observer came to know an endpoint. `direct` is true when the endpoint was read from the
 * node's own `/crawl` (first-hand) and false when it was only advertised by a lister (second-hand).
 */
export interface EndpointProvenance {
    readonly direct: boolean;
}

/**
 * Decide whether an incoming endpoint observation should replace the one currently remembered for a
 * node. A direct observation is authoritative and a listing is hearsay, so a listing must never
 * downgrade a directly observed endpoint. Every other pairing lets the incoming observation win,
 * which within equal provenance means the newer sighting (processed later) replaces the older one.
 * Both the crawl candidate set and the registry merge share this one rule so the candidate set cannot
 * flap between them.
 */
export function endpointObservationReplaces(current: EndpointProvenance, incoming: EndpointProvenance): boolean {
    return incoming.direct || !current.direct;
}
