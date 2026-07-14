import {
    decideNodeGeoChange,
    nodePublicKeyToString,
    type NodeGeoLatest,
    type NodeGeoObservation,
    type NodePublicKey,
} from '@vhs-plus/domain';
import { and, desc, eq } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { nodeEndpoint, nodeGeo } from '../schema/index.ts';

// Row and operation types
//
export type NodeGeoInsert = typeof nodeGeo.$inferInsert;

/** Input for atomically applying one GeoIP lookup result to the endpoint that was looked up. */
export interface ApplyNodeGeoLookupResultArgs {
    readonly nodePublicKey: NodePublicKey;
    readonly expectedIp: string;
    readonly checkedAt: Date;
    readonly reading: Omit<NodeGeoObservation, 'nodePublicKey' | 'observedAt' | 'ip'> | null;
}

/** Whether a GeoIP result was applied or its endpoint target had already changed. */
export type ApplyNodeGeoLookupResult = { readonly kind: 'applied' } | { readonly kind: 'stale-target' };

// Primitive writes
//
export async function appendNodeGeo(db: Db, rows: NodeGeoInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(nodeGeo).values(rows).onConflictDoNothing();
}

// Write workflows and state transitions
//
/**
 * Apply one GeoIP lookup result only while the node's current endpoint still has the looked-up IP. The
 * guarded endpoint stamp and an optional changed `node_geo` row share one transaction, so an IP move
 * makes the result a no-op and a failed geo write rolls the stamp back for retry.
 */
export async function applyNodeGeoLookupResult(
    db: Db,
    args: ApplyNodeGeoLookupResultArgs,
): Promise<ApplyNodeGeoLookupResult> {
    return db.transaction(async (tx) => {
        const stamped = await tx
            .update(nodeEndpoint)
            .set({ lastGeoCheckAt: args.checkedAt })
            .where(
                and(
                    eq(nodeEndpoint.nodePublicKey, nodePublicKeyToString(args.nodePublicKey)),
                    eq(nodeEndpoint.ip, args.expectedIp),
                ),
            )
            .returning({ nodePublicKey: nodeEndpoint.nodePublicKey });
        if (stamped.length === 0) {
            return { kind: 'stale-target' };
        }
        if (args.reading === null) {
            return { kind: 'applied' };
        }

        const observation: NodeGeoObservation = {
            nodePublicKey: args.nodePublicKey,
            observedAt: args.checkedAt,
            ip: args.expectedIp,
            ...args.reading,
        };
        const latest = await loadLatestNodeGeo(tx, nodePublicKeyToString(args.nodePublicKey));
        if (decideNodeGeoChange(latest, observation).append) {
            await appendNodeGeo(tx, [toNodeGeoRow(observation)]);
        }
        return { kind: 'applied' };
    });
}

// Private DB helpers
//
/** The node's latest persisted geo row in the shape {@link decideNodeGeoChange} compares, or null. */
async function loadLatestNodeGeo(db: Db, key: string): Promise<NodeGeoLatest> {
    const rows = await db
        .select({
            ip: nodeGeo.ip,
            lat: nodeGeo.lat,
            lon: nodeGeo.lon,
            country: nodeGeo.country,
            countryCode: nodeGeo.countryCode,
            region: nodeGeo.region,
            regionCode: nodeGeo.regionCode,
        })
        .from(nodeGeo)
        .where(eq(nodeGeo.nodePublicKey, key))
        .orderBy(desc(nodeGeo.changedAt))
        .limit(1);
    return rows[0] ?? null;
}

// Private row builders and merge rules
//
/** Persistence projection: a domain geo observation to its `node_geo` insert row. */
function toNodeGeoRow(o: NodeGeoObservation): NodeGeoInsert {
    return {
        nodePublicKey: nodePublicKeyToString(o.nodePublicKey),
        changedAt: o.observedAt,
        ip: o.ip,
        lat: o.lat,
        lon: o.lon,
        country: o.country,
        countryCode: o.countryCode,
        region: o.region,
        regionCode: o.regionCode,
    };
}
