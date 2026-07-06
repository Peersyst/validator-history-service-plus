import { it, expect, beforeAll, afterAll, afterEach } from '@jest/globals';
import { eq, sql } from 'drizzle-orm';
import {
    startTestDb,
    describeDb,
    expectRejectsWithCode,
    ensureValidationPartition,
    truncateAll,
    type TestDb,
} from './support/pg.ts';
import {
    validator,
    validation,
    negativeUnl,
    crawlRun,
    manifest,
    publisher,
    publisherManifest,
    unlList,
} from '../src/schema/index.ts';

describeDb('schema constraints', () => {
    let h: TestDb;
    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);
    afterAll(async () => {
        await h?.stop();
    });
    afterEach(async () => {
        await truncateAll(h.db);
    });

    // A 66-char upper-hex publisher id satisfying publisher_id_upper_hex, reused as the FK parent for
    // the unl_list constraint cases below.
    const PUBLISHER_ID = 'A'.repeat(66);

    // unl_list carries a FK to publisher and a composite FK to publisher_manifest, so both parents must
    // exist for a row to reach (and fail) the CHECK constraints under test rather than a FK violation.
    async function seedPublisherAndManifest(): Promise<void> {
        await h.db.insert(publisher).values({ publisherId: PUBLISHER_ID }).onConflictDoNothing();
        await h.db
            .insert(publisherManifest)
            .values({ publisherId: PUBLISHER_ID, seq: 1, observedAt: new Date(), manifestHex: 'hex' })
            .onConflictDoNothing();
    }

    it('applies migrations: an empty table is queryable', async () => {
        const rows = await h.db.select().from(validator);
        expect(rows).toEqual([]);
    });

    it('rejects a validation for an unknown validator (anchor-first contract)', async () => {
        await ensureValidationPartition(h.db, 100);
        await expectRejectsWithCode(
            h.db.insert(validation).values({
                validatorMasterKey: 'UNKNOWN',
                ledgerIndex: 100,
                ledgerHash: 'HASH',
                status: 'full',
                arrivalTime: new Date(),
            }),
            '23503', // foreign_key_violation
        );
    });

    it('retains divergent validations for the same (validator, ledger_index) via ledger_hash in the PK', async () => {
        await h.db.insert(validator).values({ masterKey: 'V3', firstSeen: new Date() }).onConflictDoNothing();
        await ensureValidationPartition(h.db, 42);
        await h.db.insert(validation).values([
            {
                validatorMasterKey: 'V3',
                ledgerIndex: 42,
                ledgerHash: 'HASH_A',
                status: 'full',
                arrivalTime: new Date(),
            },
            {
                validatorMasterKey: 'V3',
                ledgerIndex: 42,
                ledgerHash: 'HASH_B',
                status: 'full',
                arrivalTime: new Date(),
            },
        ]);
        const rows = await h.db.select().from(validation).where(eq(validation.validatorMasterKey, 'V3'));
        expect(rows).toHaveLength(2);
    });

    it('accepts a validation for an unknown ledger_index (no ledger FK by design)', async () => {
        await h.db.insert(validator).values({ masterKey: 'V1', firstSeen: new Date() }).onConflictDoNothing();
        await ensureValidationPartition(h.db, 999999);
        await h.db.insert(validation).values({
            validatorMasterKey: 'V1',
            ledgerIndex: 999999,
            ledgerHash: 'HASH',
            status: 'full',
            arrivalTime: new Date(),
        });
        const rows = await h.db.select().from(validation).where(eq(validation.validatorMasterKey, 'V1'));
        expect(rows).toHaveLength(1);
    });

    it('rejects validation statuses outside the known set', async () => {
        await h.db.insert(validator).values({ masterKey: 'V5', firstSeen: new Date() }).onConflictDoNothing();
        await ensureValidationPartition(h.db, 100);
        await expectRejectsWithCode(
            h.db.insert(validation).values({
                validatorMasterKey: 'V5',
                ledgerIndex: 100,
                ledgerHash: 'HASH',
                status: 'ful' as 'full',
                arrivalTime: new Date(),
            }),
            '23514',
        );
    });

    it('rejects crawl_run results outside the known set', async () => {
        await expectRejectsWithCode(
            h.db.insert(crawlRun).values({
                startedAt: new Date(),
                result: sql`'stuck'`,
            }),
            '23514',
        );
    });

    it('rejects contradictory crawl_run lifecycle states', async () => {
        await expectRejectsWithCode(
            h.db.insert(crawlRun).values({
                startedAt: new Date('2026-04-01T00:00:00.000Z'),
                result: 'success',
            }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(crawlRun).values({
                startedAt: new Date('2026-04-01T00:01:00.000Z'),
                finishedAt: new Date('2026-04-01T00:02:00.000Z'),
            }),
            '23514',
        );
    });

    it('rejects a second open crawl_run', async () => {
        await h.db.insert(crawlRun).values({ startedAt: new Date('2026-04-01T00:00:00.000Z') });
        await expectRejectsWithCode(
            h.db.insert(crawlRun).values({ startedAt: new Date('2026-04-01T00:01:00.000Z') }),
            '23505',
        );
    });

    it('rejects a second open negative_unl interval for the same validator', async () => {
        await h.db.insert(validator).values({ masterKey: 'V2', firstSeen: new Date() }).onConflictDoNothing();
        await h.db.insert(negativeUnl).values({ validatorMasterKey: 'V2', disabledFromIndex: 100 });
        await expectRejectsWithCode(
            h.db.insert(negativeUnl).values({ validatorMasterKey: 'V2', disabledFromIndex: 200 }),
            '23505', // unique_violation (negative_unl_one_open)
        );
    });

    it('rejects a backwards negative_unl interval (disabled_to < disabled_from)', async () => {
        await h.db.insert(validator).values({ masterKey: 'V4', firstSeen: new Date() }).onConflictDoNothing();
        await expectRejectsWithCode(
            h.db.insert(negativeUnl).values({ validatorMasterKey: 'V4', disabledFromIndex: 300, disabledToIndex: 200 }),
            '23514', // check_violation (negative_unl_interval_order)
        );
    });

    it('rejects a revocation manifest that still carries a signing key (manifest_revoked_shape)', async () => {
        await h.db.insert(validator).values({ masterKey: 'V6', firstSeen: new Date() }).onConflictDoNothing();
        await expectRejectsWithCode(
            h.db.insert(manifest).values({
                masterKey: 'V6',
                seq: 1,
                observedAt: new Date(),
                signingKey: 'SIGNING_KEY',
                revoked: true,
            }),
            '23514', // check_violation (manifest_revoked_shape)
        );
    });

    it('rejects a publisher id that is not 66 upper-hex chars (publisher_id_upper_hex)', async () => {
        await expectRejectsWithCode(
            h.db.insert(publisher).values({ publisherId: 'ed0123' }),
            '23514', // check_violation (publisher_id_upper_hex): lowercase and too short
        );
    });

    it('rejects a revocation publisher manifest that still carries a signing key (publisher_manifest_revoked_shape)', async () => {
        await h.db.insert(publisher).values({ publisherId: PUBLISHER_ID }).onConflictDoNothing();
        await expectRejectsWithCode(
            h.db.insert(publisherManifest).values({
                publisherId: PUBLISHER_ID,
                seq: 1,
                observedAt: new Date(),
                signingKey: 'SIGNING_KEY',
                revoked: true,
                manifestHex: 'publisher-manifest-hex',
            }),
            '23514', // check_violation (publisher_manifest_revoked_shape)
        );
    });

    it('rejects an unl_list version outside the supported set (unl_list_version_check)', async () => {
        await seedPublisherAndManifest();
        await expectRejectsWithCode(
            h.db.insert(unlList).values({
                publisherId: PUBLISHER_ID,
                listSequence: 1,
                version: 3,
                sourceUri: 'https://example.test/unl',
                expirationTime: new Date('2027-01-01T00:00:00.000Z'),
                acceptedAt: new Date(),
                blob: 'blob',
                blobSha256: 'A'.repeat(64),
                signature: 'sig',
                publisherManifestSeq: 1,
            }),
            '23514', // check_violation (unl_list_version_check)
        );
    });

    it('rejects an unl_list whose expiration is not after its effective time (unl_list_expiration_after_effective)', async () => {
        await seedPublisherAndManifest();
        await expectRejectsWithCode(
            h.db.insert(unlList).values({
                publisherId: PUBLISHER_ID,
                listSequence: 1,
                version: 1,
                sourceUri: 'https://example.test/unl',
                effectiveTime: new Date('2027-01-01T00:00:00.000Z'),
                expirationTime: new Date('2026-01-01T00:00:00.000Z'),
                acceptedAt: new Date(),
                blob: 'blob',
                blobSha256: 'A'.repeat(64),
                signature: 'sig',
                publisherManifestSeq: 1,
            }),
            '23514', // check_violation (unl_list_expiration_after_effective)
        );
    });
});
