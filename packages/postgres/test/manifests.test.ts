import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import { parseNodePublicKey, Result } from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import type { Db } from '../src/db.ts';
import * as manifests from '../src/repositories/manifests.ts';
import * as validators from '../src/repositories/validators.ts';
import { collectorEvent, manifest, manifestFirstRelay, node, validator } from '../src/schema/index.ts';
import { activeManifestSeq, revocationManifestSeq, signingKey, validatorKey } from './support/repository-fixtures.ts';
import {
    deferred,
    describeDb,
    expectRejectsWithCode,
    firstRow,
    startTestDb,
    truncateAll,
    waitForConcurrentLockWait,
    type TestDb,
} from './support/pg.ts';

// Read a manifest row's system transaction stamp. An UPDATE (even to identical values) rewrites the
// tuple and advances xmin, so an unchanged xmin proves no tuple update was issued.
async function manifestRowVersion(db: Db): Promise<string> {
    const result = await db.execute(sql`select xmin::text as xmin from manifest limit 1`);
    return (result.rows[0] as { xmin: string }).xmin;
}

async function manifestFirstRelayRowVersion(db: Db, seq: number): Promise<string> {
    const result = await db.execute(
        sql`select xmin::text as xmin from manifest_first_relay where seq = ${seq} limit 1`,
    );
    return (result.rows[0] as { xmin: string }).xmin;
}

function nodeKey(value: string) {
    const result = parseNodePublicKey(value);
    if (Result.isError(result)) throw result.error;
    return result.value;
}

describeDb('manifests', () => {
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

    // Real canonical validator signing keys for manifest conflict fixtures. A persisted non-null
    // signing key must parse at the boundary, so these replace placeholder strings. 'n94Dw...' sorts
    // canonically ahead of 'n9Jqf...', which pins the evidence tie-break winner.
    const earlierSigningKey = 'n94DwExqkZmG313EigtAftFsLbQmEig4bTqmZo6A3j4PZorfLkBT';
    const laterSigningKey = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc';

    it('reconcileManifests stores a revocation manifest with a null signing key', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await manifests.reconcileManifests(h.db, [
            { masterKey: 'V1', seq: 4294967295, observedAt: new Date(), signingKey: null, revoked: true },
        ]);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).signingKey).toBeNull();
        expect(firstRow(rows).revoked).toBe(true);
    });

    it('reconcileManifests rejects a corrupt non-null persisted signing key instead of reading it as a revocation', async () => {
        // Only a persisted SQL null is revocation evidence. A non-null signing key the observer wrote
        // must be canonical, so a corrupt one is an impossible state: the boundary parser throws rather
        // than silently degrading it to a null key and mis-arbitrating the conflict.
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await h.db.insert(manifest).values({
            masterKey: 'V1',
            seq: 1,
            observedAt: new Date(),
            signingKey: 'corrupt-signing-key',
            revoked: false,
        });

        // A conflicting candidate forces the merge to read the persisted evidence at the boundary.
        await expect(
            manifests.reconcileManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: new Date(), signingKey: earlierSigningKey, revoked: false },
            ]),
        ).rejects.toThrow('canonical base58 validator public');
    });

    it('reconcileManifests replays an exact row when revoked uses its database default', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        const row = { masterKey: 'V1', seq: 1, observedAt: new Date(), signingKey: 'SK' };

        const inserted = await manifests.reconcileManifests(h.db, [row]);
        const replayed = await manifests.reconcileManifests(h.db, [row]);

        expect(inserted).toEqual({ accepted: [row], conflicted: [] });
        expect(replayed).toEqual({ accepted: [row], conflicted: [] });
        expect(await h.db.select().from(manifest)).toHaveLength(1);
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    it('reconcileManifests replays exact rows and records conflicting sequence evidence', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        const row = {
            masterKey: 'V1',
            seq: 1,
            observedAt: new Date(),
            signingKey: earlierSigningKey,
            revoked: false,
        };
        await manifests.reconcileManifests(h.db, [row]);
        await manifests.reconcileManifests(h.db, [row]);

        await manifests.reconcileManifests(h.db, [
            { masterKey: 'V1', seq: 1, observedAt: new Date(), signingKey: laterSigningKey, revoked: false },
        ]);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).signingKey).toBe(earlierSigningKey);
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('manifest_conflict');
    });

    it('reconcileManifests folds same-batch duplicates instead of failing the multi-row upsert', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        const streamCopy = {
            masterKey: 'V1',
            seq: 1,
            observedAt: new Date(),
            signingKey: 'SK',
            revoked: false,
            manifestHex: null,
        };
        const backfillCopy = {
            masterKey: 'V1',
            seq: 1,
            observedAt: new Date(),
            signingKey: 'SK',
            revoked: false,
            manifestHex: 'AB',
        };

        await manifests.reconcileManifests(h.db, [streamCopy, backfillCopy]);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).manifestHex).toBe('AB');
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    it('reconcileManifests lets verified evidence supersede a persisted unverified claim', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await manifests.reconcileManifests(h.db, [
            {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date(),
                signingKey: laterSigningKey,
                revoked: false,
                manifestHex: null,
            },
        ]);

        await manifests.reconcileManifests(h.db, [
            {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date(),
                signingKey: earlierSigningKey,
                domain: 'example.com',
                revoked: false,
                manifestHex: 'AB',
            },
        ]);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).signingKey).toBe(earlierSigningKey);
        expect(firstRow(rows).domain).toBe('example.com');
        expect(firstRow(rows).manifestHex).toBe('AB');
        // The superseded FORGED claim is displaced, so its sighting leaves as a conflict event.
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('manifest_conflict');
    });

    it('reconcileManifests keeps verified evidence when a conflicting unverified claim arrives later', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await manifests.reconcileManifests(h.db, [
            {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date(),
                signingKey: earlierSigningKey,
                revoked: false,
                manifestHex: 'AB',
            },
        ]);

        await manifests.reconcileManifests(h.db, [
            {
                masterKey: 'V1',
                seq: 1,
                observedAt: new Date(),
                signingKey: laterSigningKey,
                revoked: false,
                manifestHex: null,
            },
        ]);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).signingKey).toBe(earlierSigningKey);
        expect(firstRow(rows).manifestHex).toBe('AB');
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('manifest_conflict');
    });

    it('reconcileManifests records conflicts for superseded in-batch unverified claims', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        const claim = {
            masterKey: 'V1',
            seq: 1,
            observedAt: new Date(),
            signingKey: laterSigningKey,
            revoked: false,
        };
        const claimReplay = { ...claim };
        const verified = {
            masterKey: 'V1',
            seq: 1,
            observedAt: new Date(),
            signingKey: earlierSigningKey,
            revoked: false,
            manifestHex: 'AB',
        };

        const result = await manifests.reconcileManifests(h.db, [claim, claimReplay, verified]);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).signingKey).toBe(earlierSigningKey);
        expect(firstRow(rows).manifestHex).toBe('AB');
        expect(result.accepted).toEqual([verified]);
        // Both losing inputs stay in the returned split, but claim and its exact replay are the same
        // sighting, so they collapse to one recorded conflict event.
        expect(result.conflicted).toEqual([claim, claimReplay]);
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(events.every((event) => event.reason === 'manifest_conflict')).toBe(true);
    });

    it('reconcileManifests records one conflict when a replayed persisted row is displaced by an earlier candidate', async () => {
        // 'n94a...' sorts canonically ahead of 'n9Jq...', so the earlier candidate wins the fold and
        // displaces the persisted row whether or not a replay of that row rides along.
        const winningKey = 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb';
        const persistedKey = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc';
        const observedAt = new Date('2026-01-01T00:00:00.000Z');
        const persisted = {
            masterKey: 'V1',
            seq: 1,
            observedAt,
            signingKey: persistedKey,
            revoked: false,
            manifestHex: null,
        };
        const earlier = { ...persisted, signingKey: winningKey };
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: observedAt }]);
        await manifests.reconcileManifests(h.db, [persisted]);

        // The exact replay lands in conflicted and the persisted row it mirrors is displaced by the
        // earlier candidate. Both point at the same sighting, so exactly one conflict event is written.
        const replay = { ...persisted };
        const result = await manifests.reconcileManifests(h.db, [replay, earlier]);

        expect(result.accepted).toEqual([earlier]);
        expect(result.conflicted).toEqual([replay]);
        expect(firstRow(await h.db.select().from(manifest)).signingKey).toBe(winningKey);
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('manifest_conflict');
        expect(firstRow(events).observedAt).toEqual(observedAt);
    });

    it('reconcileManifests keeps distinct conflict sightings as separate events', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        const verified = {
            masterKey: 'V1',
            seq: 1,
            observedAt: new Date('2026-01-03T00:00:00.000Z'),
            signingKey: earlierSigningKey,
            revoked: false,
            manifestHex: 'AB',
        };
        // Same evidence, distinct observation times: the sighting key includes observedAt, so neither
        // collapses into the other.
        const claimEarly = {
            masterKey: 'V1',
            seq: 1,
            observedAt: new Date('2026-01-01T00:00:00.000Z'),
            signingKey: laterSigningKey,
            revoked: false,
            manifestHex: null,
        };
        const claimLate = { ...claimEarly, observedAt: new Date('2026-01-02T00:00:00.000Z') };

        const result = await manifests.reconcileManifests(h.db, [claimEarly, claimLate, verified]);

        expect(result.accepted).toEqual([verified]);
        expect(result.conflicted).toEqual([claimEarly, claimLate]);
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(2);
        expect(new Set(events.map((event) => event.observedAt.getTime()))).toEqual(
            new Set([claimEarly.observedAt.getTime(), claimLate.observedAt.getTime()]),
        );
    });

    it('reconcileManifests keeps a null-domain and an empty-domain conflict sighting as separate events', async () => {
        // Two losing claims that agree on every field except domain (SQL null versus empty string) are
        // distinct sightings. The conflict-sighting key serializes domain unambiguously, so null never
        // collides with '' and each claim records its own conflict event instead of collapsing to one.
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        const observedAt = new Date('2026-01-01T00:00:00.000Z');
        const nullDomainClaim = {
            masterKey: 'V1',
            seq: 1,
            observedAt,
            signingKey: earlierSigningKey,
            domain: null,
            revoked: false,
            manifestHex: null,
        };
        const emptyDomainClaim = { ...nullDomainClaim, domain: '' };
        const verified = {
            masterKey: 'V1',
            seq: 1,
            observedAt,
            signingKey: earlierSigningKey,
            domain: 'example.com',
            revoked: false,
            manifestHex: 'AB',
        };

        const result = await manifests.reconcileManifests(h.db, [nullDomainClaim, emptyDomainClaim, verified]);

        expect(result.accepted).toEqual([verified]);
        expect(result.conflicted).toEqual([nullDomainClaim, emptyDomainClaim]);
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(2);
    });

    it('reconcileManifests resolves divergent in-batch evidence independently of input order', async () => {
        const exact = {
            masterKey: 'V1',
            seq: 1,
            observedAt: new Date('2026-01-01T00:00:00.000Z'),
            signingKey: earlierSigningKey,
            revoked: false,
            manifestHex: 'AA',
        };
        const divergent = {
            ...exact,
            observedAt: new Date('2026-01-02T00:00:00.000Z'),
            signingKey: laterSigningKey,
            manifestHex: 'BB',
        };

        for (const candidates of [
            [divergent, exact],
            [exact, divergent],
        ]) {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: exact.observedAt }]);
            await manifests.reconcileManifests(h.db, [exact]);

            const result = await manifests.reconcileManifests(h.db, candidates);

            expect(result.accepted).toEqual([exact]);
            expect(result.conflicted).toEqual([divergent]);
            expect(firstRow(await h.db.select().from(manifest)).signingKey).toBe(earlierSigningKey);
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('manifest_conflict');
            expect(firstRow(events).observedAt).toEqual(divergent.observedAt);
            await truncateAll(h.db);
        }
    });

    it('reconcileManifests chooses the same in-batch winner without a persisted row in both input orders', async () => {
        // The comparator parses persisted signing keys at the boundary, so the tie-break runs over
        // canonical keys: 'n94a...' sorts ahead of 'n9Jq...' and wins whichever order it arrives in.
        const preferredKey = 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb';
        const divergentKey = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc';
        const preferred = {
            masterKey: 'V1',
            seq: 1,
            observedAt: new Date('2026-01-01T00:00:00.000Z'),
            signingKey: preferredKey,
            revoked: false,
        };
        const divergent = {
            ...preferred,
            observedAt: new Date('2026-01-02T00:00:00.000Z'),
            signingKey: divergentKey,
        };

        for (const candidates of [
            [divergent, preferred],
            [preferred, divergent],
        ]) {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: preferred.observedAt }]);

            const result = await manifests.reconcileManifests(h.db, candidates);

            expect(result.accepted).toEqual([preferred]);
            expect(result.conflicted).toEqual([divergent]);
            expect(firstRow(await h.db.select().from(manifest)).signingKey).toBe(preferredKey);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(1);
            await truncateAll(h.db);
        }
    });

    it('reconcileManifests preserves verified supersede classification in both input orders', async () => {
        const claim = {
            masterKey: 'V1',
            seq: 1,
            observedAt: new Date('2026-01-01T00:00:00.000Z'),
            signingKey: laterSigningKey,
            revoked: false,
            manifestHex: null,
        };
        const verified = {
            ...claim,
            observedAt: new Date('2026-01-02T00:00:00.000Z'),
            signingKey: earlierSigningKey,
            manifestHex: 'AA',
        };

        for (const candidates of [
            [claim, verified],
            [verified, claim],
        ]) {
            await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: claim.observedAt }]);

            const result = await manifests.reconcileManifests(h.db, candidates);

            expect(result.accepted).toEqual([verified]);
            expect(result.conflicted).toEqual([claim]);
            expect(firstRow(await h.db.select().from(manifest)).signingKey).toBe(earlierSigningKey);
            expect(await h.db.select().from(collectorEvent)).toHaveLength(1);
            await truncateAll(h.db);
        }
    });

    it('reconcileManifests keeps the earliest observed_at whether replays land in one batch or split', async () => {
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        const t2 = new Date('2026-01-02T00:00:00.000Z');
        const at = (observedAt: Date) => ({
            masterKey: 'V1',
            seq: 1,
            observedAt,
            signingKey: 'SK',
            revoked: false,
            manifestHex: null,
        });
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);

        // One call: the fold keeps the earliest observed_at even when the later sighting is first.
        await manifests.reconcileManifests(h.db, [at(t2), at(t1)]);
        const oneCall = await h.db.select().from(manifest);
        expect(oneCall).toHaveLength(1);
        expect(firstRow(oneCall).observedAt).toEqual(t1);

        // Two calls, later sighting first: the persisted-row upsert must reach the same final row.
        await truncateAll(h.db);
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
        await manifests.reconcileManifests(h.db, [at(t2)]);
        await manifests.reconcileManifests(h.db, [at(t1)]);
        const twoCalls = await h.db.select().from(manifest);
        expect(twoCalls).toHaveLength(1);
        expect(firstRow(twoCalls).observedAt).toEqual(t1);
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    it('reconcileManifests keeps the earliest observed_at when replays arrive earliest-first across batches', async () => {
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        const t2 = new Date('2026-01-02T00:00:00.000Z');
        const at = (observedAt: Date) => ({
            masterKey: 'V1',
            seq: 1,
            observedAt,
            signingKey: 'SK',
            revoked: false,
            manifestHex: null,
        });
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
        await manifests.reconcileManifests(h.db, [at(t1)]);
        await manifests.reconcileManifests(h.db, [at(t2)]);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).observedAt).toEqual(t1);
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    it('reconcileManifests adopts the verified evidence observed_at when it supersedes a persisted claim', async () => {
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        const t2 = new Date('2026-01-02T00:00:00.000Z');
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
        await manifests.reconcileManifests(h.db, [
            {
                masterKey: 'V1',
                seq: 1,
                observedAt: t1,
                signingKey: laterSigningKey,
                revoked: false,
                manifestHex: null,
            },
        ]);
        await manifests.reconcileManifests(h.db, [
            {
                masterKey: 'V1',
                seq: 1,
                observedAt: t2,
                signingKey: earlierSigningKey,
                domain: 'example.com',
                revoked: false,
                manifestHex: 'AB',
            },
        ]);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).signingKey).toBe(earlierSigningKey);
        expect(firstRow(rows).manifestHex).toBe('AB');
        // The displaced claim's earlier timestamp leaves with the claim. The verified sighting stays.
        expect(firstRow(rows).observedAt).toEqual(t2);
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('manifest_conflict');
        expect(firstRow(events).observedAt).toEqual(t1);
    });

    it('reconcileManifests keeps the earliest observed_at for a blobless-then-verified replay whether folded or split', async () => {
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        const t2 = new Date('2026-01-02T00:00:00.000Z');
        const claim = {
            masterKey: 'V1',
            seq: 1,
            observedAt: t1,
            signingKey: 'SK',
            revoked: false,
            manifestHex: null,
        };
        const verified = {
            masterKey: 'V1',
            seq: 1,
            observedAt: t2,
            signingKey: 'SK',
            revoked: false,
            manifestHex: 'AB',
        };
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);

        // One batch: the fold classifies matching-field evidence as a replay and keeps the earliest sighting.
        await manifests.reconcileManifests(h.db, [claim, verified]);
        const oneBatch = await h.db.select().from(manifest);
        expect(oneBatch).toHaveLength(1);
        expect(firstRow(oneBatch).manifestHex).toBe('AB');
        expect(firstRow(oneBatch).observedAt).toEqual(t1);

        // Split across two calls: the persisted-row upsert must reach the same final row (t1, not t2).
        await truncateAll(h.db);
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
        await manifests.reconcileManifests(h.db, [claim]);
        await manifests.reconcileManifests(h.db, [verified]);
        const split = await h.db.select().from(manifest);
        expect(split).toHaveLength(1);
        expect(firstRow(split).manifestHex).toBe('AB');
        expect(firstRow(split).observedAt).toEqual(t1);
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    it('reconcileManifests adopts the verified observed_at for a diverging supersede whether folded or split', async () => {
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        const t2 = new Date('2026-01-02T00:00:00.000Z');
        const claim = {
            masterKey: 'V1',
            seq: 1,
            observedAt: t1,
            signingKey: laterSigningKey,
            domain: 'forged.example',
            revoked: false,
            manifestHex: null,
        };
        const verified = {
            masterKey: 'V1',
            seq: 1,
            observedAt: t2,
            signingKey: earlierSigningKey,
            domain: 'example.com',
            revoked: false,
            manifestHex: 'AB',
        };
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);

        // One batch: the fold supersedes the diverging claim and the verified sighting rides in with it.
        await manifests.reconcileManifests(h.db, [claim, verified]);
        const oneBatch = await h.db.select().from(manifest);
        expect(oneBatch).toHaveLength(1);
        expect(firstRow(oneBatch).domain).toBe('example.com');
        expect(firstRow(oneBatch).observedAt).toEqual(t2);

        // Split across two calls: the persisted-row upsert supersedes with the same final row (t2).
        await truncateAll(h.db);
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
        await manifests.reconcileManifests(h.db, [claim]);
        await manifests.reconcileManifests(h.db, [verified]);
        const split = await h.db.select().from(manifest);
        expect(split).toHaveLength(1);
        expect(firstRow(split).domain).toBe('example.com');
        expect(firstRow(split).observedAt).toEqual(t2);
        const splitEvents = await h.db.select().from(collectorEvent);
        expect(splitEvents).toHaveLength(1);
        expect(firstRow(splitEvents).reason).toBe('manifest_conflict');
        expect(firstRow(splitEvents).observedAt).toEqual(t1);
    });

    it('reconcileManifests records a conflict for a concurrently committed claim displaced by verified evidence', async () => {
        const claim = {
            masterKey: 'V1',
            seq: 1,
            observedAt: new Date('2026-01-01T00:00:00.000Z'),
            signingKey: laterSigningKey,
            revoked: false,
            manifestHex: null,
        };
        const verified = {
            ...claim,
            observedAt: new Date('2026-01-02T00:00:00.000Z'),
            signingKey: earlierSigningKey,
            manifestHex: 'AA',
        };
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: claim.observedAt }]);
        const claimWritten = deferred();
        const releaseClaim = deferred();
        const claimTransaction = h.db.transaction(async (tx) => {
            await manifests.reconcileManifests(tx, [claim]);
            claimWritten.resolve();
            await releaseClaim.promise;
        });
        await claimWritten.promise;

        const verifiedWrite = manifests.reconcileManifests(h.db, [verified]);
        await waitForConcurrentLockWait(h.db);
        releaseClaim.resolve();
        await Promise.all([claimTransaction, verifiedWrite]);

        const row = firstRow(await h.db.select().from(manifest));
        expect(row.signingKey).toBe(earlierSigningKey);
        expect(row.manifestHex).toBe('AA');
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('manifest_conflict');
        expect(firstRow(events).observedAt).toEqual(claim.observedAt);
    });

    it('reconcileManifests records a conflict for the persisted claim displaced by a verified supersede', async () => {
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        const t2 = new Date('2026-01-02T00:00:00.000Z');
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
        await manifests.reconcileManifests(h.db, [
            {
                masterKey: 'V1',
                seq: 1,
                observedAt: t1,
                signingKey: laterSigningKey,
                revoked: false,
                manifestHex: null,
            },
        ]);
        await manifests.reconcileManifests(h.db, [
            {
                masterKey: 'V1',
                seq: 1,
                observedAt: t2,
                signingKey: earlierSigningKey,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).signingKey).toBe(earlierSigningKey);
        expect(firstRow(rows).manifestHex).toBe('AA');
        // The displaced claim's sighting leaves with the claim, symmetric with foldManifestRows.
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('manifest_conflict');
        expect(firstRow(events).observedAt).toEqual(t1);
    });

    it('reconcileManifests emits no event when verified evidence just coalesces a blob into a matching claim', async () => {
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        const t2 = new Date('2026-01-02T00:00:00.000Z');
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
        await manifests.reconcileManifests(h.db, [
            { masterKey: 'V1', seq: 1, observedAt: t1, signingKey: 'SK', revoked: false, manifestHex: null },
        ]);
        await manifests.reconcileManifests(h.db, [
            { masterKey: 'V1', seq: 1, observedAt: t2, signingKey: 'SK', revoked: false, manifestHex: 'AA' },
        ]);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).manifestHex).toBe('AA');
        expect(firstRow(rows).observedAt).toEqual(t1);
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    it('reconcileManifests replaces a persisted verified row with a canonically earlier one across batches, both orders', async () => {
        // Two signature-verified manifests for the same (master, seq): validator equivocation. The
        // in-memory signing-key cache arbitrates this live with compareManifestCandidates, so
        // persistence must reach the same canonical winner across flushes or a restart would flip
        // attribution back. B sorts canonically ahead of A ('n94a...' < 'n9Jqf...'), so B is the
        // durable winner whichever flush it lands in.
        const masterKey = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
        const a = {
            masterKey,
            seq: 7,
            observedAt: new Date('2026-01-02T00:00:00.000Z'),
            signingKey: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
            domain: null,
            revoked: false,
            manifestHex: 'BB',
        };
        const b = {
            masterKey,
            seq: 7,
            observedAt: new Date('2026-01-01T00:00:00.000Z'),
            signingKey: 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb',
            domain: null,
            revoked: false,
            manifestHex: 'AA',
        };

        for (const [firstFlush, secondFlush] of [
            [a, b],
            [b, a],
        ] as const) {
            await validators.insertValidatorIdentities(h.db, [{ masterKey, firstSeen: b.observedAt }]);
            await manifests.reconcileManifests(h.db, [firstFlush]);
            const result = await manifests.reconcileManifests(h.db, [secondFlush]);

            // B wins either way: replacing A when it is the later flush, surviving A when it is the earlier.
            const bIsSecond = secondFlush === b;
            expect(result.accepted).toEqual(bIsSecond ? [b] : []);
            expect(result.conflicted).toEqual(bIsSecond ? [] : [a]);

            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).signingKey).toBe(b.signingKey);
            expect(firstRow(rows).manifestHex).toBe('AA');

            // The boot snapshot that reseeds the signing-key cache carries B, so a restart agrees
            // with the live cache and never flips attribution back to A.
            const snapshot = await manifests.loadSigningKeyResolverSnapshot(h.db);
            expect(snapshot).toHaveLength(1);
            expect(firstRow(snapshot).signingKey).toBe(b.signingKey);
            expect(firstRow(snapshot).seq).toBe(7);

            // A's sighting always leaves as the conflict, whether A was displaced or arrived and lost.
            const events = await h.db.select().from(collectorEvent);
            expect(events).toHaveLength(1);
            expect(firstRow(events).reason).toBe('manifest_conflict');
            expect(firstRow(events).observedAt).toEqual(a.observedAt);

            await truncateAll(h.db);
        }
    });

    it('reconcileManifests records a conflict when a canonically earlier verified blob displaces a same-evidence persisted one', async () => {
        // Two signature-verified manifests for one (master, seq) that agree on signing key, domain,
        // and revocation but carry different manifest blobs: blob-only validator equivocation. 'AA'
        // sorts canonically ahead of 'BB', so the earlier blob replaces the persisted one. The
        // displaced verified sighting must still leave as a conflict, never silently erased.
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        const t2 = new Date('2026-01-02T00:00:00.000Z');
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
        await manifests.reconcileManifests(h.db, [
            {
                masterKey: 'V1',
                seq: 1,
                observedAt: t1,
                signingKey: earlierSigningKey,
                domain: 'example.com',
                revoked: false,
                manifestHex: 'BB',
            },
        ]);
        const result = await manifests.reconcileManifests(h.db, [
            {
                masterKey: 'V1',
                seq: 1,
                observedAt: t2,
                signingKey: earlierSigningKey,
                domain: 'example.com',
                revoked: false,
                manifestHex: 'AA',
            },
        ]);

        expect(result.accepted.map((row) => row.manifestHex)).toEqual(['AA']);
        expect(result.conflicted).toHaveLength(0);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).manifestHex).toBe('AA');
        expect(firstRow(rows).observedAt).toEqual(t2);
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('manifest_conflict');
        expect(firstRow(events).observedAt).toEqual(t1);
    });

    it('reconcileManifests conflicts a losing verified blob and issues no tuple update for the kept winner', async () => {
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        const t2 = new Date('2026-01-02T00:00:00.000Z');
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
        await manifests.reconcileManifests(h.db, [
            {
                masterKey: 'V1',
                seq: 1,
                observedAt: t1,
                signingKey: earlierSigningKey,
                domain: 'example.com',
                revoked: false,
                manifestHex: 'AA',
            },
        ]);
        const before = await manifestRowVersion(h.db);

        // 'BB' loses to the persisted 'AA', so the persisted row stays and no update is written.
        const result = await manifests.reconcileManifests(h.db, [
            {
                masterKey: 'V1',
                seq: 1,
                observedAt: t2,
                signingKey: earlierSigningKey,
                domain: 'example.com',
                revoked: false,
                manifestHex: 'BB',
            },
        ]);

        expect(result.accepted).toHaveLength(0);
        expect(result.conflicted.map((row) => row.manifestHex)).toEqual(['BB']);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).manifestHex).toBe('AA');
        expect(firstRow(rows).observedAt).toEqual(t1);
        // The losing input's sighting still surfaces as a conflict.
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('manifest_conflict');
        expect(firstRow(events).observedAt).toEqual(t2);
        // No tuple update for the losing conflict: the row's system version is unchanged.
        expect(await manifestRowVersion(h.db)).toBe(before);
    });

    it('reconcileManifests accepts an exact replay without rewriting the persisted row', async () => {
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
        const row = {
            masterKey: 'V1',
            seq: 1,
            observedAt: t1,
            signingKey: 'SK',
            domain: 'example.com',
            revoked: false,
            manifestHex: 'AA',
        };
        await manifests.reconcileManifests(h.db, [row]);
        const before = await manifestRowVersion(h.db);

        const result = await manifests.reconcileManifests(h.db, [{ ...row }]);

        // Replay is accepted for classification but writes nothing: identical evidence and observedAt.
        expect(result.accepted).toHaveLength(1);
        expect(result.conflicted).toHaveLength(0);
        expect(await manifestRowVersion(h.db)).toBe(before);
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    const masterKey = validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf');
    const signingKeyValue = signingKey('n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc');

    it('recordManifestObservations anchors the validator and replays idempotently', async () => {
        const observation = {
            evidence: 'claim' as const,
            masterKey,
            seq: activeManifestSeq(4),
            observedAt: new Date('2026-05-01T00:00:01.000Z'),
            signingKey: signingKeyValue,
            domain: 'example.com',
            revoked: false as const,
        };
        await manifests.recordManifestObservations(h.db, [observation]);
        await manifests.recordManifestObservations(h.db, [observation]);

        expect(await h.db.select().from(validator)).toHaveLength(1);
        const rows = await h.db.select().from(manifest);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).signingKey).toBe('n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc');
        expect(firstRow(rows).domain).toBe('example.com');
        expect(firstRow(rows).revoked).toBe(false);
        expect(await h.db.select().from(manifestFirstRelay)).toHaveLength(0);
    });

    it('recordManifestFacts keeps the earliest relay by event time and input order for ties', async () => {
        const nodeA = nodeKey('n9KhZeFGmuMKLUJNnqu9RWfL3B9jU5zLD9tgEUucPszHabhipWRm');
        const nodeB = nodeKey('n9KnrJwfYAF7ozjUiMgnvc6HzwTsKpe68LJ6iVf7MDntMTdzXhkK');
        const earlierAt = new Date('2026-05-01T00:00:01.000Z');
        const laterAt = new Date('2026-05-01T00:00:02.000Z');
        const manifestAt = (observedAt: Date, seq = 4) => ({
            evidence: 'claim' as const,
            masterKey,
            seq: activeManifestSeq(seq),
            observedAt,
            signingKey: signingKeyValue,
            domain: 'example.com',
            revoked: false as const,
        });

        // Reverse input order proves the in-batch fold chooses event time rather than array position.
        await manifests.recordManifestFacts(h.db, [
            { manifest: manifestAt(laterAt), reportingNodePublicKey: nodeB },
            { manifest: manifestAt(earlierAt), reportingNodePublicKey: nodeA },
        ]);

        expect(await h.db.select().from(node)).toHaveLength(2);
        expect(await h.db.select().from(manifestFirstRelay)).toEqual([
            expect.objectContaining({
                masterKey,
                seq: 4,
                reportingNodePublicKey: nodeA,
                firstObservedAt: earlierAt,
            }),
        ]);

        const beforeLaterObservation = await manifestFirstRelayRowVersion(h.db, 4);
        await manifests.recordManifestFacts(h.db, [
            {
                manifest: manifestAt(new Date('2026-05-01T00:00:03.000Z')),
                reportingNodePublicKey: nodeB,
            },
        ]);
        expect(await manifestFirstRelayRowVersion(h.db, 4)).toBe(beforeLaterObservation);

        const earliestAt = new Date('2026-05-01T00:00:00.000Z');
        await manifests.recordManifestFacts(h.db, [
            { manifest: manifestAt(earliestAt), reportingNodePublicKey: nodeB },
        ]);
        expect(await h.db.select().from(manifestFirstRelay)).toEqual([
            expect.objectContaining({
                reportingNodePublicKey: nodeB,
                firstObservedAt: earliestAt,
            }),
        ]);

        // Millisecond ties preserve callback order: the first fact in the batch wins, and a later
        // batch at the same timestamp cannot rewrite that observer-visible first relay.
        await manifests.recordManifestFacts(h.db, [
            { manifest: manifestAt(earliestAt, 5), reportingNodePublicKey: nodeB },
            { manifest: manifestAt(earliestAt, 5), reportingNodePublicKey: nodeA },
        ]);
        expect(await h.db.select().from(manifestFirstRelay)).toEqual(
            expect.arrayContaining([
                expect.objectContaining({ seq: 5, reportingNodePublicKey: nodeB, firstObservedAt: earliestAt }),
            ]),
        );
        const beforeEqualTimeObservation = await manifestFirstRelayRowVersion(h.db, 5);
        await manifests.recordManifestFacts(h.db, [
            { manifest: manifestAt(earliestAt, 5), reportingNodePublicKey: nodeA },
        ]);
        expect(await manifestFirstRelayRowVersion(h.db, 5)).toBe(beforeEqualTimeObservation);
    });

    it('manifest first-relay rows require both manifest and reporting-node anchors', async () => {
        const reportingNodePublicKey = nodeKey('n9KhZeFGmuMKLUJNnqu9RWfL3B9jU5zLD9tgEUucPszHabhipWRm');
        const observedAt = new Date('2026-05-01T00:00:01.000Z');
        await h.db.insert(node).values({ publicKey: reportingNodePublicKey, firstSeen: observedAt });
        await expectRejectsWithCode(
            h.db.insert(manifestFirstRelay).values({
                masterKey,
                seq: 4,
                reportingNodePublicKey,
                firstObservedAt: observedAt,
            }),
            '23503',
        );

        await manifests.recordManifestObservations(h.db, [
            {
                evidence: 'claim',
                masterKey,
                seq: activeManifestSeq(4),
                observedAt,
                signingKey: signingKeyValue,
                domain: null,
                revoked: false,
            },
        ]);
        await expectRejectsWithCode(
            h.db.insert(manifestFirstRelay).values({
                masterKey,
                seq: 4,
                reportingNodePublicKey: nodeKey('n9KnrJwfYAF7ozjUiMgnvc6HzwTsKpe68LJ6iVf7MDntMTdzXhkK'),
                firstObservedAt: observedAt,
            }),
            '23503',
        );
    });

    it('recordManifestObservations stores a revocation with a null signing key', async () => {
        await manifests.recordManifestObservations(h.db, [
            {
                evidence: 'claim',
                masterKey,
                seq: revocationManifestSeq(),
                observedAt: new Date('2026-05-01T00:00:02.000Z'),
                signingKey: null,
                domain: null,
                revoked: true,
            },
        ]);

        const row = firstRow(await h.db.select().from(manifest));
        expect(row.seq).toBe(0xffffffff);
        expect(row.signingKey).toBeNull();
        expect(row.revoked).toBe(true);
    });
});
