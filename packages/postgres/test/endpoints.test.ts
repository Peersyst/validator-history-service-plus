import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from '@jest/globals';
import {
    nodePublicKeyToString,
    parseNodePublicKey,
    Result,
    type NodeGeoObservation,
    type NodeProbeObservation,
    type NodePublicKey,
} from '@vhs-plus/domain';
import { eq, sql } from 'drizzle-orm';
import * as endpoints from '../src/repositories/endpoints.ts';
import * as nodeGeoRepository from '../src/repositories/node-geo.ts';
import * as nodeProbes from '../src/repositories/node-probes.ts';
import * as nodeIdentities from '../src/repositories/node-identities.ts';
import * as nodeObservations from '../src/repositories/node-observations.ts';
import { probeWritableLowerBound } from '../src/probe-partitioning.ts';
import { collectorEvent, node, nodeEndpoint, nodeEndpointChange, nodeGeo, nodeProbe } from '../src/schema/index.ts';
import {
    describeDb,
    dropAllProbePartitions,
    expectRejectsWithCode,
    firstRow,
    startTestDb,
    truncateAll,
    type TestDb,
} from './support/pg.ts';

// Canonical node keys: a 33-byte compressed key (0x02 prefix) encoded to base64, parsed to the branded
// type. The stored text column is its canonical string form, so tests compare against nodePublicKeyToString.
function nodeKeyBytes(fillByte: number): NodePublicKey {
    const bytes = new Uint8Array(33).fill(fillByte);
    bytes[0] = 0x02;
    const parsed = parseNodePublicKey(Buffer.from(bytes).toString('base64'));
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function keyStr(key: NodePublicKey): string {
    return nodePublicKeyToString(key);
}

const KEY_A = nodeKeyBytes(0x11);
const KEY_B = nodeKeyBytes(0x22);
const STR_A = keyStr(KEY_A);
const STR_B = keyStr(KEY_B);

async function seedNode(db: TestDb['db'], key: NodePublicKey, firstSeen: Date): Promise<void> {
    await nodeIdentities.insertNodeIdentities(db, [{ publicKey: keyStr(key), firstSeen }]);
}

// One direct node observation with fully parsed coverage, for the endpoint-history transaction tests.
function nodeObs(key: NodePublicKey, observedAt: Date) {
    return {
        nodePublicKey: key,
        observedAt,
        direct: true as const,
        version: '2.0.0',
        serverState: 'full',
        oldestLedger: 100,
        newestLedger: 200,
        ledgerRanges: 1,
        ledgerCount: 101,
    };
}

function geoObs(over: Partial<NodeGeoObservation> = {}): NodeGeoObservation {
    return {
        nodePublicKey: KEY_A,
        observedAt: new Date('2026-06-01T00:00:00.000Z'),
        ip: '10.0.0.1',
        lat: 45.5,
        lon: -122.6,
        country: 'United States',
        countryCode: 'US',
        region: 'Oregon',
        regionCode: 'OR',
        ...over,
    };
}

async function applyGeoReading(db: TestDb['db'], observation: NodeGeoObservation) {
    return nodeGeoRepository.applyNodeGeoLookupResult(db, {
        nodePublicKey: observation.nodePublicKey,
        expectedIp: observation.ip,
        checkedAt: observation.observedAt,
        reading: {
            lat: observation.lat,
            lon: observation.lon,
            country: observation.country,
            countryCode: observation.countryCode,
            region: observation.region,
            regionCode: observation.regionCode,
        },
    });
}

async function applyGeoCheck(db: TestDb['db'], nodePublicKey: NodePublicKey, expectedIp: string, checkedAt: Date) {
    return nodeGeoRepository.applyNodeGeoLookupResult(db, { nodePublicKey, expectedIp, checkedAt, reading: null });
}

function probeObs(
    over: Partial<Extract<NodeProbeObservation, { readonly result: 'success' }>> = {},
): NodeProbeObservation {
    return {
        nodePublicKey: KEY_A,
        observedAt: new Date('2026-06-01T12:30:00.000Z'),
        rttMs: 42,
        result: 'success',
        ...over,
    };
}

describeDb('node endpoints', () => {
    let h: TestDb;

    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
        await dropAllProbePartitions(h.db);
    });

    afterAll(async () => {
        await h.stop();
    });

    describe('applyNodeEndpoints', () => {
        it('inserts a row and updates ip, port, and last_seen on conflict', async () => {
            await seedNode(h.db, KEY_A, new Date('2026-06-01T00:00:00.000Z'));
            const t1 = new Date('2026-06-01T00:00:00.000Z');
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: t1 },
            ]);

            const t2 = new Date('2026-06-01T01:00:00.000Z');
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '9.9.9.9', peerPort: 51235, lastSeen: t2 },
            ]);

            const rows = await h.db.select().from(nodeEndpoint);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows)).toMatchObject({ ip: '9.9.9.9', peerPort: 51235 });
            expect(firstRow(rows).lastSeen).toEqual(t2);
        });

        it('returns early on an empty batch', async () => {
            await endpoints.applyNodeEndpoints(h.db, []);
            expect(await h.db.select().from(nodeEndpoint)).toHaveLength(0);
        });

        it('preserves last_geo_check_at when the ip is unchanged', async () => {
            await seedNode(h.db, KEY_A, new Date('2026-06-01T00:00:00.000Z'));
            const checkedAt = new Date('2026-06-01T00:30:00.000Z');
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: new Date('2026-06-01T00:00:00.000Z') },
            ]);
            await applyGeoCheck(h.db, KEY_A, '1.1.1.1', checkedAt);

            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: new Date('2026-06-01T02:00:00.000Z') },
            ]);

            const row = firstRow(await h.db.select().from(nodeEndpoint));
            expect(row.lastGeoCheckAt).toEqual(checkedAt);
        });

        it('resets last_geo_check_at to null when the ip changes', async () => {
            await seedNode(h.db, KEY_A, new Date('2026-06-01T00:00:00.000Z'));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: new Date('2026-06-01T00:00:00.000Z') },
            ]);
            await applyGeoCheck(h.db, KEY_A, '1.1.1.1', new Date('2026-06-01T00:30:00.000Z'));

            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '2.2.2.2', peerPort: 2459, lastSeen: new Date('2026-06-01T02:00:00.000Z') },
            ]);

            const row = firstRow(await h.db.select().from(nodeEndpoint));
            expect(row.ip).toBe('2.2.2.2');
            expect(row.lastGeoCheckAt).toBeNull();
        });

        it('accepts valid port boundaries and rejects ports outside the network range', async () => {
            await seedNode(h.db, KEY_A, new Date('2026-06-01T00:00:00.000Z'));
            await seedNode(h.db, KEY_B, new Date('2026-06-01T00:00:00.000Z'));
            const lastSeen = new Date('2026-06-01T01:00:00.000Z');
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 1, lastSeen },
                { nodePublicKey: STR_B, ip: '2.2.2.2', peerPort: 65_535, lastSeen },
            ]);

            for (const port of [0, -1, 65_536]) {
                await expectRejectsWithCode(
                    endpoints.applyNodeEndpoints(h.db, [
                        { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: port, lastSeen },
                    ]),
                    '23514',
                );
            }
        });

        it('requires the node identity row first (FK)', async () => {
            await expectRejectsWithCode(
                endpoints.applyNodeEndpoints(h.db, [
                    {
                        nodePublicKey: STR_A,
                        ip: '1.1.1.1',
                        peerPort: 2459,
                        lastSeen: new Date('2026-06-01T00:00:00.000Z'),
                    },
                ]),
                '23503',
            );
        });
    });

    describe('applyNodeEndpoints change history', () => {
        const t = (hour: string): Date => new Date(`2026-06-01T${hour}:00:00.000Z`);

        it('creates no change row on initial discovery', async () => {
            await seedNode(h.db, KEY_A, t('00'));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: t('00') },
            ]);
            expect(await h.db.select().from(nodeEndpoint)).toHaveLength(1);
            expect(await h.db.select().from(nodeEndpointChange)).toHaveLength(0);
        });

        it('appends exactly one change row with old and new values when the ip moves', async () => {
            await seedNode(h.db, KEY_A, t('00'));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: t('00') },
            ]);
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '2.2.2.2', peerPort: 51235, lastSeen: t('01') },
            ]);

            const changes = await h.db.select().from(nodeEndpointChange);
            expect(changes).toHaveLength(1);
            expect(firstRow(changes)).toMatchObject({
                nodePublicKey: STR_A,
                previousIp: '1.1.1.1',
                previousPeerPort: 2459,
                newIp: '2.2.2.2',
                newPeerPort: 51235,
            });
            expect(firstRow(changes).changedAt).toEqual(t('01'));
            expect(firstRow(await h.db.select().from(nodeEndpoint))).toMatchObject({ ip: '2.2.2.2', peerPort: 51235 });
        });

        it('appends a change row on a port-only move and keeps the geo-check stamp', async () => {
            await seedNode(h.db, KEY_A, t('00'));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: t('00') },
            ]);
            const checkedAt = new Date('2026-06-01T00:30:00.000Z');
            await applyGeoCheck(h.db, KEY_A, '1.1.1.1', checkedAt);
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 51235, lastSeen: t('01') },
            ]);

            const changes = await h.db.select().from(nodeEndpointChange);
            expect(changes).toHaveLength(1);
            expect(firstRow(changes)).toMatchObject({
                previousIp: '1.1.1.1',
                newIp: '1.1.1.1',
                previousPeerPort: 2459,
                newPeerPort: 51235,
            });
            // A port-only move keeps the geo-check stamp (same host, same location).
            expect(firstRow(await h.db.select().from(nodeEndpoint)).lastGeoCheckAt).toEqual(checkedAt);
        });

        it('appends no change row on an unchanged refresh but advances last_seen', async () => {
            await seedNode(h.db, KEY_A, t('00'));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: t('00') },
            ]);
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: t('02') },
            ]);
            expect(await h.db.select().from(nodeEndpointChange)).toHaveLength(0);
            expect(firstRow(await h.db.select().from(nodeEndpoint)).lastSeen).toEqual(t('02'));
        });

        it('is idempotent on an exact change replay at the same (node, changed_at)', async () => {
            await seedNode(h.db, KEY_A, t('00'));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: t('00') },
            ]);
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '2.2.2.2', peerPort: 2459, lastSeen: t('01') },
            ]);
            // Rewind the current row to the pre-move endpoint to simulate a retried transaction that
            // re-attempts the exact same (node, changed_at) move; identical values stay idempotent.
            await h.db.update(nodeEndpoint).set({ ip: '1.1.1.1' }).where(eq(nodeEndpoint.nodePublicKey, STR_A));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '2.2.2.2', peerPort: 2459, lastSeen: t('01') },
            ]);
            expect(await h.db.select().from(nodeEndpointChange)).toHaveLength(1);
        });

        it('raises a typed conflict and rolls back on a different move at the same (node, changed_at)', async () => {
            await seedNode(h.db, KEY_A, t('00'));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: t('00') },
            ]);
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '2.2.2.2', peerPort: 2459, lastSeen: t('01') },
            ]);
            // Rewind current and re-apply a DIFFERENT new value at the same changed_at: a real conflict.
            await h.db.update(nodeEndpoint).set({ ip: '1.1.1.1' }).where(eq(nodeEndpoint.nodePublicKey, STR_A));
            await expect(
                endpoints.applyNodeEndpoints(h.db, [
                    { nodePublicKey: STR_A, ip: '9.9.9.9', peerPort: 2459, lastSeen: t('01') },
                ]),
            ).rejects.toBeInstanceOf(endpoints.NodeEndpointChangeConflictError);
            // The original change row is intact.
            const changes = await h.db.select().from(nodeEndpointChange);
            expect(changes).toHaveLength(1);
            expect(firstRow(changes)).toMatchObject({ newIp: '2.2.2.2' });
        });

        it('raises a typed conflict and rolls back differing same-key moves within one batch', async () => {
            await seedNode(h.db, KEY_A, t('00'));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: t('00') },
            ]);

            await expect(
                endpoints.applyNodeEndpoints(h.db, [
                    { nodePublicKey: STR_A, ip: '2.2.2.2', peerPort: 2459, lastSeen: t('01') },
                    { nodePublicKey: STR_A, ip: '3.3.3.3', peerPort: 2459, lastSeen: t('01') },
                ]),
            ).rejects.toBeInstanceOf(endpoints.NodeEndpointChangeConflictError);

            expect(firstRow(await h.db.select().from(nodeEndpoint))).toMatchObject({
                ip: '1.1.1.1',
                peerPort: 2459,
                lastSeen: t('00'),
            });
            expect(await h.db.select().from(nodeEndpointChange)).toHaveLength(0);
        });

        it('rolls back the current endpoint and change row together when the transaction fails', async () => {
            await nodeObservations.recordNodeObservations(
                h.db,
                [nodeObs(KEY_A, t('00'))],
                [{ nodePublicKey: KEY_A, ip: '1.1.1.1', peerPort: 2459 }],
            );

            // A batch that moves node A but also carries an invalid port for node B fails on the port-range
            // check, so node A's staged change row and current update roll back with it.
            await expectRejectsWithCode(
                nodeObservations.recordNodeObservations(
                    h.db,
                    [nodeObs(KEY_A, t('01')), nodeObs(KEY_B, t('01'))],
                    [
                        { nodePublicKey: KEY_A, ip: '2.2.2.2', peerPort: 2459 },
                        { nodePublicKey: KEY_B, ip: '3.3.3.3', peerPort: 0 },
                    ],
                ),
                '23514',
            );

            expect(
                firstRow(await h.db.select().from(nodeEndpoint).where(eq(nodeEndpoint.nodePublicKey, STR_A))),
            ).toMatchObject({
                ip: '1.1.1.1',
            });
            expect(await h.db.select().from(nodeEndpointChange)).toHaveLength(0);
        });
    });

    describe('applyNodeGeoLookupResult', () => {
        it('stamps last_geo_check_at without appending geo for a result without a reading', async () => {
            await seedNode(h.db, KEY_A, new Date('2026-06-01T00:00:00.000Z'));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: new Date('2026-06-01T00:00:00.000Z') },
            ]);
            const checkedAt = new Date('2026-06-01T03:00:00.000Z');
            const result = await applyGeoCheck(h.db, KEY_A, '1.1.1.1', checkedAt);

            expect(result).toEqual({ kind: 'applied' });
            const row = firstRow(await h.db.select().from(nodeEndpoint));
            expect(row.lastGeoCheckAt).toEqual(checkedAt);
            expect(await h.db.select().from(nodeGeo)).toHaveLength(0);
        });

        it('does not stamp or append when the endpoint IP changed after target selection', async () => {
            await seedNode(h.db, KEY_A, new Date('2026-06-01T00:00:00.000Z'));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '2.2.2.2', peerPort: 2459, lastSeen: new Date('2026-06-01T01:00:00.000Z') },
            ]);

            const result = await applyGeoReading(
                h.db,
                geoObs({ ip: '1.1.1.1', observedAt: new Date('2026-06-01T02:00:00.000Z') }),
            );

            expect(result).toEqual({ kind: 'stale-target' });
            expect(firstRow(await h.db.select().from(nodeEndpoint))).toMatchObject({
                ip: '2.2.2.2',
                lastGeoCheckAt: null,
            });
            expect(await h.db.select().from(nodeGeo)).toHaveLength(0);
        });

        it('rolls the check stamp back when appending the geo changelog fails', async () => {
            await seedNode(h.db, KEY_A, new Date('2026-06-01T00:00:00.000Z'));
            await endpoints.applyNodeEndpoints(h.db, [
                {
                    nodePublicKey: STR_A,
                    ip: '10.0.0.1',
                    peerPort: 2459,
                    lastSeen: new Date('2026-06-01T01:00:00.000Z'),
                },
            ]);
            await h.db.execute(
                sql`alter table node_geo add constraint node_geo_test_reject check (country <> 'reject')`,
            );
            try {
                await expectRejectsWithCode(applyGeoReading(h.db, geoObs({ country: 'reject' })), '23514');
            } finally {
                await h.db.execute(sql`alter table node_geo drop constraint node_geo_test_reject`);
            }

            expect(firstRow(await h.db.select().from(nodeEndpoint)).lastGeoCheckAt).toBeNull();
            expect(await h.db.select().from(nodeGeo)).toHaveLength(0);
        });
    });

    describe('loadProbeTargets', () => {
        it('returns only endpoints seen at or after the recency cutoff', async () => {
            await seedNode(h.db, KEY_A, new Date('2026-06-01T00:00:00.000Z'));
            await seedNode(h.db, KEY_B, new Date('2026-06-01T00:00:00.000Z'));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: new Date('2026-06-01T10:00:00.000Z') },
                {
                    nodePublicKey: STR_B,
                    ip: '2.2.2.2',
                    peerPort: 51235,
                    lastSeen: new Date('2026-06-01T01:00:00.000Z'),
                },
            ]);

            const targets = await endpoints.loadProbeTargets(h.db, {
                recencyCutoff: new Date('2026-06-01T05:00:00.000Z'),
            });
            expect(targets).toHaveLength(1);
            expect(firstRow(targets)).toMatchObject({ nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459 });
        });
    });

    describe('loadGeoTargets', () => {
        it('returns nodes never checked or checked before the staleness cutoff, still recently seen', async () => {
            await seedNode(h.db, KEY_A, new Date('2026-06-01T00:00:00.000Z'));
            await seedNode(h.db, KEY_B, new Date('2026-06-01T00:00:00.000Z'));
            // A: recently seen, never geo-checked -> a target.
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: new Date('2026-06-01T10:00:00.000Z') },
            ]);
            // B: recently seen but geo-checked after the staleness cutoff -> not a target.
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_B, ip: '2.2.2.2', peerPort: 2459, lastSeen: new Date('2026-06-01T10:00:00.000Z') },
            ]);
            await applyGeoCheck(h.db, KEY_B, '2.2.2.2', new Date('2026-06-01T09:30:00.000Z'));

            const targets = await endpoints.loadGeoTargets(h.db, {
                stalenessCutoff: new Date('2026-06-01T05:00:00.000Z'),
                recencyCutoff: new Date('2026-06-01T08:00:00.000Z'),
            });
            expect(targets).toHaveLength(1);
            expect(firstRow(targets)).toMatchObject({ nodePublicKey: STR_A, ip: '1.1.1.1' });
        });

        it('drops a node that is stale but no longer recently seen', async () => {
            await seedNode(h.db, KEY_A, new Date('2026-06-01T00:00:00.000Z'));
            await endpoints.applyNodeEndpoints(h.db, [
                { nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459, lastSeen: new Date('2026-06-01T01:00:00.000Z') },
            ]);
            const targets = await endpoints.loadGeoTargets(h.db, {
                stalenessCutoff: new Date('2026-06-01T05:00:00.000Z'),
                recencyCutoff: new Date('2026-06-01T04:00:00.000Z'),
            });
            expect(targets).toHaveLength(0);
        });
    });

    describe('recordNodeObservations with direct endpoints', () => {
        it('anchors the node identity before upserting its endpoint', async () => {
            const observedAt = new Date('2026-06-01T00:00:01.000Z');
            await nodeObservations.recordNodeObservations(
                h.db,
                [
                    {
                        nodePublicKey: KEY_A,
                        observedAt,
                        direct: true,
                        version: '2.0.0',
                        serverState: 'full',
                        oldestLedger: 100,
                        newestLedger: 200,
                        ledgerRanges: 1,
                        ledgerCount: 101,
                    },
                ],
                [{ nodePublicKey: KEY_A, ip: '1.1.1.1', peerPort: 2459 }],
            );

            expect(await h.db.select().from(node)).toHaveLength(1);
            const rows = await h.db.select().from(nodeEndpoint);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows)).toMatchObject({ nodePublicKey: STR_A, ip: '1.1.1.1', peerPort: 2459 });
            expect(firstRow(rows).lastSeen).toEqual(observedAt);
        });

        it('persists no endpoint when the crawl supplied none (listed-only node)', async () => {
            await nodeObservations.recordNodeObservations(
                h.db,
                [
                    {
                        nodePublicKey: KEY_A,
                        observedAt: new Date('2026-06-01T00:00:01.000Z'),
                        direct: false,
                        version: '2.0.0',
                        serverState: null,
                        oldestLedger: null,
                        newestLedger: null,
                        ledgerRanges: null,
                        ledgerCount: null,
                    },
                ],
                [],
            );
            expect(await h.db.select().from(node)).toHaveLength(1);
            expect(await h.db.select().from(nodeEndpoint)).toHaveLength(0);
        });

        it('rejects an endpoint without a matching observation', async () => {
            await expect(
                nodeObservations.recordNodeObservations(
                    h.db,
                    [
                        {
                            nodePublicKey: KEY_A,
                            observedAt: new Date('2026-06-01T00:00:01.000Z'),
                            direct: true,
                            version: null,
                            serverState: null,
                            oldestLedger: null,
                            newestLedger: null,
                            ledgerRanges: null,
                            ledgerCount: null,
                        },
                    ],
                    [{ nodePublicKey: KEY_B, ip: '2.2.2.2', peerPort: 51235 }],
                ),
            ).rejects.toThrow(`direct endpoint ${STR_B} requires a matching node observation`);
        });

        it('rejects direct-endpoint-only input instead of silently ignoring it', async () => {
            await expect(
                nodeObservations.recordNodeObservations(
                    h.db,
                    [],
                    [{ nodePublicKey: KEY_A, ip: '1.1.1.1', peerPort: 2459 }],
                ),
            ).rejects.toThrow(`direct endpoint ${STR_A} requires a matching node observation`);
        });

        it('uses each matching observation timestamp for multiple endpoints', async () => {
            const observedAtA = new Date('2026-06-01T00:00:01.000Z');
            const observedAtB = new Date('2026-06-01T00:00:02.000Z');
            await nodeObservations.recordNodeObservations(
                h.db,
                [
                    {
                        nodePublicKey: KEY_A,
                        observedAt: observedAtA,
                        direct: true,
                        version: null,
                        serverState: null,
                        oldestLedger: null,
                        newestLedger: null,
                        ledgerRanges: null,
                        ledgerCount: null,
                    },
                    {
                        nodePublicKey: KEY_B,
                        observedAt: observedAtB,
                        direct: true,
                        version: null,
                        serverState: null,
                        oldestLedger: null,
                        newestLedger: null,
                        ledgerRanges: null,
                        ledgerCount: null,
                    },
                ],
                [
                    { nodePublicKey: KEY_A, ip: '1.1.1.1', peerPort: 2459 },
                    { nodePublicKey: KEY_B, ip: '2.2.2.2', peerPort: 51235 },
                ],
            );

            const rows = await h.db.select().from(nodeEndpoint).orderBy(nodeEndpoint.nodePublicKey);
            expect(rows).toEqual([
                expect.objectContaining({ nodePublicKey: STR_A, lastSeen: observedAtA }),
                expect.objectContaining({ nodePublicKey: STR_B, lastSeen: observedAtB }),
            ]);
        });

        it('keeps fully empty input as a no-op', async () => {
            await nodeObservations.recordNodeObservations(h.db, [], [], []);
            expect(await h.db.select().from(node)).toHaveLength(0);
            expect(await h.db.select().from(nodeEndpoint)).toHaveLength(0);
        });
    });

    describe('applyNodeGeoLookupResult geo changelog', () => {
        beforeEach(async () => {
            await seedNode(h.db, KEY_A, new Date('2026-06-01T00:00:00.000Z'));
            await endpoints.applyNodeEndpoints(h.db, [
                {
                    nodePublicKey: STR_A,
                    ip: '10.0.0.1',
                    peerPort: 2459,
                    lastSeen: new Date('2026-06-01T00:00:00.000Z'),
                },
            ]);
        });

        it('appends the first reading and stamps the matching endpoint', async () => {
            await applyGeoReading(h.db, geoObs());
            expect(await h.db.select().from(nodeGeo)).toHaveLength(1);
            expect(firstRow(await h.db.select().from(nodeEndpoint)).lastGeoCheckAt).toEqual(
                new Date('2026-06-01T00:00:00.000Z'),
            );
        });

        it('no-ops when the reading is unchanged', async () => {
            await applyGeoReading(h.db, geoObs({ observedAt: new Date('2026-06-01T00:00:00.000Z') }));
            await applyGeoReading(h.db, geoObs({ observedAt: new Date('2026-06-02T00:00:00.000Z') }));
            expect(await h.db.select().from(nodeGeo)).toHaveLength(1);
            expect(firstRow(await h.db.select().from(nodeEndpoint)).lastGeoCheckAt).toEqual(
                new Date('2026-06-02T00:00:00.000Z'),
            );
        });

        it('appends a new row when a geo field changes', async () => {
            await applyGeoReading(
                h.db,
                geoObs({ country: 'United States', observedAt: new Date('2026-06-01T00:00:00.000Z') }),
            );
            await applyGeoReading(
                h.db,
                geoObs({ country: 'Germany', observedAt: new Date('2026-06-02T00:00:00.000Z') }),
            );
            expect(await h.db.select().from(nodeGeo)).toHaveLength(2);
        });
    });

    describe('recordNodeProbes', () => {
        const now = new Date('2026-06-01T13:00:00.000Z');
        const hotWindowMs = 3_600_000;

        it('creates a partition per distinct covering hour and inserts the rows', async () => {
            await nodeProbes.recordNodeProbes(
                h.db,
                [
                    probeObs({ observedAt: new Date('2026-06-01T13:15:00.000Z'), rttMs: 10 }),
                    probeObs({ observedAt: new Date('2026-06-01T13:45:00.000Z'), rttMs: 20 }),
                    probeObs({ observedAt: new Date('2026-06-01T14:05:00.000Z'), rttMs: 30 }),
                ],
                { now: new Date('2026-06-01T14:30:00.000Z'), hotWindowMs },
            );

            const partitions = await h.db.execute(
                sql`select c.relname as name
                    from pg_inherits i join pg_class c on c.oid = i.inhrelid
                    join pg_class p on p.oid = i.inhparent where p.relname = 'node_probe' order by c.relname`,
            );
            const names = (partitions.rows as unknown as ReadonlyArray<{ name: string }>).map((r) => r.name);
            expect(names).toEqual(['node_probe_p2026060113', 'node_probe_p2026060114']);
            expect(await h.db.select().from(nodeProbe)).toHaveLength(3);
        });

        it('caches confirmed partition names only after the batch transaction commits', async () => {
            const observedAt = new Date('2026-06-01T12:30:00.000Z');
            const confirmedPartitions = new Set<string>();
            await expectRejectsWithCode(
                nodeProbes.recordNodeProbes(h.db, [probeObs({ observedAt, rttMs: 1e19 })], {
                    now,
                    hotWindowMs,
                    confirmedPartitions,
                }),
                '22003',
            );
            expect(confirmedPartitions).toEqual(new Set());

            await nodeProbes.recordNodeProbes(h.db, [probeObs({ observedAt })], {
                now,
                hotWindowMs,
                confirmedPartitions,
            });
            expect(confirmedPartitions).toEqual(new Set(['node_probe_p2026060112']));
        });

        it('marks admitted hours dirty for incremental rollup rebuilding', async () => {
            const dirtyRollupHourVersions = new Map<number, number>();
            await nodeProbes.recordNodeProbes(
                h.db,
                [
                    probeObs({ observedAt: new Date('2026-06-01T13:15:00.000Z') }),
                    probeObs({ observedAt: new Date('2026-06-01T13:45:00.000Z') }),
                    probeObs({ observedAt: new Date('2026-06-01T14:05:00.000Z') }),
                ],
                { now: new Date('2026-06-01T14:30:00.000Z'), hotWindowMs, dirtyRollupHourVersions },
            );

            expect(dirtyRollupHourVersions).toEqual(
                new Map([
                    [new Date('2026-06-01T13:00:00.000Z').getTime(), 2],
                    [new Date('2026-06-01T14:00:00.000Z').getTime(), 1],
                ]),
            );
        });

        it('is idempotent on (node_public_key, observed_at)', async () => {
            const observedAt = new Date('2026-06-01T12:30:00.000Z');
            await nodeProbes.recordNodeProbes(h.db, [probeObs({ observedAt, rttMs: 11 })], { now, hotWindowMs });
            await nodeProbes.recordNodeProbes(h.db, [probeObs({ observedAt, rttMs: 99 })], { now, hotWindowMs });
            const rows = await h.db.select().from(nodeProbe);
            expect(rows).toHaveLength(1);
            // onConflictDoNothing keeps the first row.
            expect(firstRow(rows).rttMs).toBe(11);
        });

        it('rejects rows in complete hours, admits the writable boundary, and admits newer rows', async () => {
            const bound = probeWritableLowerBound(now, hotWindowMs);
            const oneMsBefore = new Date(bound.getTime() - 1);
            const atBound = new Date(bound.getTime());
            const newer = new Date(bound.getTime() + 3_600_000);

            await nodeProbes.recordNodeProbes(
                h.db,
                [
                    probeObs({ observedAt: oneMsBefore }),
                    probeObs({ observedAt: atBound }),
                    probeObs({ observedAt: newer }),
                ],
                { now, hotWindowMs },
            );

            const rows = await h.db.select().from(nodeProbe).orderBy(nodeProbe.observedAt);
            expect(rows.map((r) => r.observedAt.getTime())).toEqual([atBound.getTime(), newer.getTime()]);
        });

        it('records a stale_observation collector_event for each rejected complete-hour row', async () => {
            const bound = probeWritableLowerBound(now, hotWindowMs);
            await nodeProbes.recordNodeProbes(h.db, [probeObs({ observedAt: new Date(bound.getTime() - 10_000) })], {
                now,
                hotWindowMs,
            });

            expect(await h.db.select().from(nodeProbe)).toHaveLength(0);
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events)).toMatchObject({
                kind: 'probe_rejected',
                reason: 'stale_observation',
                subject: STR_A,
            });
        });

        it('returns early on an empty batch (no partitions, no rows)', async () => {
            await nodeProbes.recordNodeProbes(h.db, [], { now, hotWindowMs });
            expect(await h.db.select().from(nodeProbe)).toHaveLength(0);
            const partitions = await h.db.execute(
                sql`select count(*)::int as n from pg_inherits i join pg_class p on p.oid = i.inhparent where p.relname = 'node_probe'`,
            );
            expect((partitions.rows[0] as { n: number }).n).toBe(0);
        });
    });
});
