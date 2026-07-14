import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import { eq } from 'drizzle-orm';
import * as nodeGeoRepository from '../src/repositories/node-geo.ts';
import * as nodeProbes from '../src/repositories/node-probes.ts';
import * as nodeIdentities from '../src/repositories/node-identities.ts';
import * as nodeObservations from '../src/repositories/node-observations.ts';
import { node, nodeCoverage, nodeGeo, nodeProbe, nodePruneEvent, nodeState, nodeVersion } from '../src/schema/index.ts';
import {
    describeDb,
    ensureProbePartition,
    expectRejectsWithCode,
    firstRow,
    startTestDb,
    truncateAll,
    type TestDb,
} from './support/pg.ts';

describeDb('nodes', () => {
    let h: TestDb;

    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
    });

    afterAll(async () => {
        await h?.stop();
    });

    it('insertNodeIdentities is idempotent and keeps the first first_seen', async () => {
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        await nodeIdentities.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: t1 }]);
        await nodeIdentities.insertNodeIdentities(h.db, [
            { publicKey: 'N1', firstSeen: new Date('2026-02-01T00:00:00.000Z') },
        ]);
        const rows = await h.db.select().from(node).where(eq(node.publicKey, 'N1'));
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).firstSeen.toISOString()).toBe(t1.toISOString());
    });

    it('appendNodeGeo stores one row per placement change and dedupes on (node, changed_at)', async () => {
        await nodeIdentities.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: new Date() }]);
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        const t2 = new Date('2026-02-01T00:00:00.000Z');
        await nodeGeoRepository.appendNodeGeo(h.db, [
            {
                nodePublicKey: 'N1',
                changedAt: t1,
                ip: '1.1.1.1',
                lat: 1,
                lon: 2,
                country: 'US',
                countryCode: 'US',
                region: 'Oregon',
                regionCode: 'OR',
            },
        ]);
        await nodeGeoRepository.appendNodeGeo(h.db, [
            { nodePublicKey: 'N1', changedAt: t1, ip: '1.1.1.1', lat: 1, lon: 2 },
        ]); // dup changed_at
        await nodeGeoRepository.appendNodeGeo(h.db, [
            { nodePublicKey: 'N1', changedAt: t2, ip: '2.2.2.2', lat: 9, lon: 9, country: 'DE' },
        ]);
        const rows = await h.db.select().from(nodeGeo).orderBy(nodeGeo.changedAt);
        expect(rows).toHaveLength(2);
        const [first, second] = rows;
        if (first === undefined || second === undefined) {
            throw new Error('expected two node_geo rows');
        }
        expect(first.regionCode).toBe('OR');
        expect(second.country).toBe('DE');
    });

    const nodeKey = 'N1' as never;
    const t = (s: string): Date => new Date(`2026-03-01T00:00:${s}.000Z`);

    function obs(over: Partial<Parameters<typeof nodeObservations.recordNodeObservations>[1][number]> = {}) {
        return {
            nodePublicKey: nodeKey,
            observedAt: t('01'),
            direct: true,
            serverState: 'full',
            version: '2.0.0',
            oldestLedger: 100,
            newestLedger: 200,
            ledgerRanges: 1,
            ledgerCount: 101,
            ...over,
        };
    }

    // One current coverage row per node, so the whole table is the current state.
    async function currentCoverage() {
        return h.db.select().from(nodeCoverage);
    }

    async function pruneEvents() {
        return h.db.select().from(nodePruneEvent).orderBy(nodePruneEvent.observedAt);
    }

    it('appendNodeVersions stores one row per change and is idempotent per changed_at', async () => {
        await nodeIdentities.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: new Date() }]);
        await nodeObservations.appendNodeVersions(h.db, [
            { nodePublicKey: 'N1', changedAt: t('00'), version: '2.0.0' },
        ]);
        await nodeObservations.appendNodeVersions(h.db, [
            { nodePublicKey: 'N1', changedAt: t('02'), version: '2.1.0' },
        ]);
        // Same PK, different version: first write must win.
        await nodeObservations.appendNodeVersions(h.db, [
            { nodePublicKey: 'N1', changedAt: t('02'), version: '9.9.9' },
        ]);
        const rows = await h.db.select().from(nodeVersion).orderBy(nodeVersion.changedAt);
        expect(rows.map((r) => r.version)).toEqual(['2.0.0', '2.1.0']);
    });

    it('appendNodeStates stores one row per change and is idempotent per changed_at', async () => {
        await nodeIdentities.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: new Date() }]);
        await nodeObservations.appendNodeStates(h.db, [
            { nodePublicKey: 'N1', changedAt: t('00'), serverState: 'full' },
        ]);
        await nodeObservations.appendNodeStates(h.db, [
            { nodePublicKey: 'N1', changedAt: t('02'), serverState: 'syncing' },
        ]);
        await nodeObservations.appendNodeStates(h.db, [
            { nodePublicKey: 'N1', changedAt: t('02'), serverState: 'proposing' },
        ]);
        const rows = await h.db.select().from(nodeState).orderBy(nodeState.changedAt);
        expect(rows.map((r) => r.serverState)).toEqual(['full', 'syncing']);
    });

    it('recordNodeObservations appends node changelogs only when persisted values change', async () => {
        await nodeObservations.recordNodeObservations(h.db, [obs()]);
        await nodeObservations.recordNodeObservations(h.db, [
            obs({ observedAt: t('02'), newestLedger: 240, ledgerCount: 141 }),
        ]);
        await nodeObservations.recordNodeObservations(h.db, [
            obs({
                observedAt: t('03'),
                version: '2.1.0',
                serverState: 'syncing',
                newestLedger: 260,
                ledgerCount: 161,
            }),
        ]);

        expect((await h.db.select().from(nodeVersion).orderBy(nodeVersion.changedAt)).map((r) => r.version)).toEqual([
            '2.0.0',
            '2.1.0',
        ]);
        expect((await h.db.select().from(nodeState).orderBy(nodeState.changedAt)).map((r) => r.serverState)).toEqual([
            'full',
            'syncing',
        ]);
        const coverageRows = await h.db.select().from(nodeCoverage);
        expect(coverageRows).toHaveLength(1);
        expect(firstRow(coverageRows)).toMatchObject({ newestLedger: 260, ledgerCount: 161 });
    });

    it('recordNodeObservations rolls back the changelog rows when the coverage write fails', async () => {
        // 1e19 overflows a Postgres bigint (max ~9.22e18), so the final coverage insert raises
        // numeric_value_out_of_range (22003) after the node identity + version + state changelog
        // rows were already staged in the same transaction. All of it must roll back together.
        await expectRejectsWithCode(
            nodeObservations.recordNodeObservations(h.db, [obs({ ledgerCount: 1e19 })]),
            '22003',
        );

        expect(await h.db.select().from(node)).toHaveLength(0);
        expect(await h.db.select().from(nodeVersion)).toHaveLength(0);
        expect(await h.db.select().from(nodeState)).toHaveLength(0);
        expect(await h.db.select().from(nodeCoverage)).toHaveLength(0);
    });

    // Version provenance: a listing carries the lister's possibly-stale cache of a peer, so it
    // must never overwrite a directly observed version. These cases exercise the write rule in
    // changedNodeVersionRows (DOCS 5.1, 6.5). `listed` mirrors a real listed-only peer: no state.
    function listed(over: Partial<Parameters<typeof nodeObservations.recordNodeObservations>[1][number]> = {}) {
        return obs({ direct: false, serverState: null, ...over });
    }

    async function versionRows() {
        return (await h.db.select().from(nodeVersion).orderBy(nodeVersion.changedAt)).map((r) => ({
            version: r.version,
            direct: r.direct,
        }));
    }

    it('recordNodeObservations does not let a stale listing downgrade a directly observed version', async () => {
        await nodeObservations.recordNodeObservations(h.db, [obs({ version: '2.0.0' })]);
        await nodeObservations.recordNodeObservations(h.db, [listed({ observedAt: t('02'), version: '1.9.0' })]);

        // The direct 2.0.0 stands; the second-hand 1.9.0 writes no downgrade row.
        expect(await versionRows()).toEqual([{ version: '2.0.0', direct: true }]);
    });

    it('recordNodeObservations lets a direct observation correct a listed value', async () => {
        await nodeObservations.recordNodeObservations(h.db, [listed({ version: '1.9.0' })]);
        await nodeObservations.recordNodeObservations(h.db, [obs({ observedAt: t('02'), version: '2.0.0' })]);

        expect(await versionRows()).toEqual([
            { version: '1.9.0', direct: false },
            { version: '2.0.0', direct: true },
        ]);
    });

    it('recordNodeObservations updates a listed value from another listing (both second-hand)', async () => {
        await nodeObservations.recordNodeObservations(h.db, [listed({ version: '1.9.0' })]);
        await nodeObservations.recordNodeObservations(h.db, [listed({ observedAt: t('02'), version: '1.9.1' })]);

        expect(await versionRows()).toEqual([
            { version: '1.9.0', direct: false },
            { version: '1.9.1', direct: false },
        ]);
    });

    it('recordNodeObservations updates a direct value from another direct observation', async () => {
        await nodeObservations.recordNodeObservations(h.db, [obs({ version: '2.0.0' })]);
        await nodeObservations.recordNodeObservations(h.db, [obs({ observedAt: t('02'), version: '2.1.0' })]);

        expect(await versionRows()).toEqual([
            { version: '2.0.0', direct: true },
            { version: '2.1.0', direct: true },
        ]);
    });

    it('recordNodeObservations records a first-sighting listing and lets a later direct correct it', async () => {
        // First sighting is a listing -> stored as direct = false, correctable later.
        await nodeObservations.recordNodeObservations(h.db, [listed({ version: '3.0.0-rc1' })]);
        await nodeObservations.recordNodeObservations(h.db, [obs({ observedAt: t('02'), version: '3.0.0' })]);

        expect(await versionRows()).toEqual([
            { version: '3.0.0-rc1', direct: false },
            { version: '3.0.0', direct: true },
        ]);
        // node_state is untouched by the listed-only sighting (listers carry version, not state).
        expect((await h.db.select().from(nodeState).orderBy(nodeState.changedAt)).map((r) => r.serverState)).toEqual([
            'full',
        ]);
    });

    it('recordNodeObservations inserts the first current coverage row and creates the node anchor', async () => {
        await nodeObservations.recordNodeObservations(h.db, [obs()]);
        expect(await h.db.select().from(node)).toHaveLength(1);
        const rows = await currentCoverage();
        expect(rows).toHaveLength(1);
        expect(firstRow(rows)).toMatchObject({
            oldestLedger: 100,
            newestLedger: 200,
            ledgerRanges: 1,
            ledgerCount: 101,
        });
        expect(await pruneEvents()).toHaveLength(0);
    });

    it('recordNodeObservations updates the single current row in place across direct crawls', async () => {
        await nodeObservations.recordNodeObservations(h.db, [obs()]);
        await nodeObservations.recordNodeObservations(h.db, [
            obs({ observedAt: t('02'), newestLedger: 240, ledgerCount: 141 }),
        ]);
        const all = await currentCoverage();
        expect(all).toHaveLength(1); // one current row per node, updated in place
        expect(firstRow(all)).toMatchObject({ newestLedger: 240, ledgerCount: 141, oldestLedger: 100 });
        expect(firstRow(all).lastObservedAt.toISOString()).toBe(t('02').toISOString());
        expect(await pruneEvents()).toHaveLength(0);
    });

    it('recordNodeObservations appends one prune event with exact previous and new counts on a decrease', async () => {
        await nodeObservations.recordNodeObservations(h.db, [obs({ ledgerCount: 100 })]);
        await nodeObservations.recordNodeObservations(h.db, [
            obs({ observedAt: t('02'), oldestLedger: 121, newestLedger: 240, ledgerCount: 80 }),
        ]);
        const all = await currentCoverage();
        expect(all).toHaveLength(1); // still one current row, updated in place
        expect(firstRow(all)).toMatchObject({ oldestLedger: 121, newestLedger: 240, ledgerCount: 80 });

        const events = await pruneEvents();
        expect(events).toHaveLength(1);
        expect(firstRow(events)).toMatchObject({
            nodePublicKey: 'N1',
            previousLedgerCount: 100,
            newLedgerCount: 80,
            oldestLedger: 121,
        });
        expect(firstRow(events).observedAt.toISOString()).toBe(t('02').toISOString());
    });

    it('recordNodeObservations replays a prune idempotently on (node, observed_at)', async () => {
        await nodeObservations.recordNodeObservations(h.db, [obs({ ledgerCount: 100 })]);
        const decrease = obs({ observedAt: t('02'), oldestLedger: 121, newestLedger: 240, ledgerCount: 80 });
        await nodeObservations.recordNodeObservations(h.db, [decrease]);
        // Replaying the same crawl must not append a second prune event or a second current row.
        await nodeObservations.recordNodeObservations(h.db, [decrease]);
        expect(await currentCoverage()).toHaveLength(1);
        expect(await pruneEvents()).toHaveLength(1);
    });

    it('recordNodeObservations records exactly the two decreases in a 100 -> 80 -> 90 -> 70 batch', async () => {
        await nodeObservations.recordNodeObservations(h.db, [obs({ ledgerCount: 100 })]);
        await nodeObservations.recordNodeObservations(h.db, [
            obs({ observedAt: t('02'), oldestLedger: 121, ledgerCount: 80 }),
            obs({ observedAt: t('03'), oldestLedger: 111, ledgerCount: 90 }),
            obs({ observedAt: t('04'), oldestLedger: 131, ledgerCount: 70 }),
        ]);
        const current = await currentCoverage();
        expect(current).toHaveLength(1);
        expect(firstRow(current).ledgerCount).toBe(70); // final state
        // Only the two decreases against the immediately preceding current value are prune events:
        // 100 -> 80 and 90 -> 70. The 80 -> 90 increase is not.
        const events = await pruneEvents();
        expect(events.map((e) => ({ previous: e.previousLedgerCount, next: e.newLedgerCount }))).toEqual([
            { previous: 100, next: 80 },
            { previous: 90, next: 70 },
        ]);
    });

    it('recordNodeObservations leaves current coverage untouched for a second-hand observation', async () => {
        await nodeObservations.recordNodeObservations(h.db, [obs()]);
        await nodeObservations.recordNodeObservations(h.db, [
            obs({ observedAt: t('02'), direct: false, oldestLedger: 150, newestLedger: 240, ledgerCount: 91 }),
        ]);
        const all = await currentCoverage();
        expect(all).toHaveLength(1);
        // The whole row (including last_observed_at) is untouched: a listing never updates coverage.
        expect(firstRow(all)).toMatchObject({ oldestLedger: 100, newestLedger: 200, ledgerCount: 101 });
        expect(firstRow(all).lastObservedAt.toISOString()).toBe(t('01').toISOString());
        expect(await pruneEvents()).toHaveLength(0);
    });

    it('recordNodeObservations does not create a coverage row from a second-hand-only sighting', async () => {
        await nodeObservations.recordNodeObservations(h.db, [obs({ direct: false, serverState: null })]);
        expect(await currentCoverage()).toHaveLength(0);
        // A later direct reading with parsed coverage creates the first current row.
        await nodeObservations.recordNodeObservations(h.db, [obs({ observedAt: t('02'), oldestLedger: 150 })]);
        const all = await currentCoverage();
        expect(all).toHaveLength(1);
        expect(firstRow(all)).toMatchObject({ oldestLedger: 150, newestLedger: 200, ledgerCount: 101 });
        expect(await pruneEvents()).toHaveLength(0);
    });

    it('recordNodeObservations leaves current coverage untouched for a direct reading without parsed coverage', async () => {
        await nodeObservations.recordNodeObservations(h.db, [obs()]);
        await nodeObservations.recordNodeObservations(h.db, [
            obs({
                observedAt: t('02'),
                oldestLedger: null,
                newestLedger: null,
                ledgerRanges: null,
                ledgerCount: null,
            }),
        ]);
        const all = await currentCoverage();
        expect(all).toHaveLength(1);
        expect(firstRow(all).lastObservedAt.toISOString()).toBe(t('01').toISOString());
    });

    it('recordNodeObservations folds duplicate in-place updates for one node in one batch', async () => {
        await nodeObservations.recordNodeObservations(h.db, [obs()]);
        await nodeObservations.recordNodeObservations(h.db, [
            obs({ observedAt: t('02'), newestLedger: 240, ledgerCount: 141 }),
            obs({ observedAt: t('03'), newestLedger: 260, ledgerCount: 161 }),
        ]);
        const all = await currentCoverage();
        expect(all).toHaveLength(1); // both folded into the same current row
        expect(firstRow(all)).toMatchObject({ oldestLedger: 100, newestLedger: 260, ledgerCount: 161 });
        expect(firstRow(all).lastObservedAt.toISOString()).toBe(t('03').toISOString());
    });

    it('recordNodeObservations folds duplicate first sightings of a brand-new node into one current row', async () => {
        await nodeObservations.recordNodeObservations(h.db, [
            obs(),
            obs({ observedAt: t('02'), newestLedger: 240, ledgerCount: 141 }),
        ]);
        const all = await currentCoverage();
        expect(all).toHaveLength(1); // the second sighting updates the row created by the first
        expect(firstRow(all)).toMatchObject({ oldestLedger: 100, newestLedger: 240, ledgerCount: 141 });
        expect(firstRow(all).lastObservedAt.toISOString()).toBe(t('02').toISOString());
    });

    it('insertNodeProbe stores one row per probe', async () => {
        await nodeIdentities.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: new Date() }]);
        // node_probe is range partitioned by observed_at; the raw insert primitive assumes its
        // covering partition already exists (recordNodeProbes creates it, this direct test must not).
        await ensureProbePartition(h.db, t('01'));
        await nodeProbes.insertNodeProbe(h.db, [
            { nodePublicKey: 'N1', observedAt: t('01'), rttMs: 12, result: 'success' },
            { nodePublicKey: 'N1', observedAt: t('02'), rttMs: 15, result: 'success' },
        ]);
        const rows = await h.db.select().from(nodeProbe);
        expect(rows).toHaveLength(2);
    });

    it('toNodeAnchors keeps the earliest observed_at per node key', () => {
        const anchors = nodeIdentities.toNodeAnchors([
            { nodePublicKey: 'N1' as never, observedAt: t('03') },
            { nodePublicKey: 'N1' as never, observedAt: t('01') },
            { nodePublicKey: 'N2' as never, observedAt: t('02') },
        ]);
        const byKey = Object.fromEntries(anchors.map((a) => [a.publicKey, a.firstSeen.toISOString()]));
        expect(byKey['N1']).toBe(t('01').toISOString());
        expect(byKey['N2']).toBe(t('02').toISOString());
    });
});
