import { it, expect, beforeAll, afterAll, afterEach } from '@jest/globals';
import { eq, sql } from 'drizzle-orm';
import {
    applyTestMigrations,
    startTestDb,
    describeDb,
    expectRejectsWithCode,
    ensureProbePartition,
    ensureValidationPartition,
    truncateAll,
    type TestDb,
} from './support/pg.ts';
import {
    validator,
    validatorStatus,
    validation,
    equivocationEvidence,
    validationRollupDaily,
    validationRollupHourly,
    validationPartitionRollupHourly,
    negativeUnl,
    crawlRun,
    manifest,
    publisher,
    publisherManifest,
    unlList,
    unlListEntry,
    unlListCurrent,
    unlListEntryCurrent,
    unlValidatorCurrent,
    manifestCurrent,
    amendment,
    amendmentStatus,
    amendmentStatusCurrent,
    amendmentVote,
    amendmentVoteCurrent,
    amendmentVoteEntry,
    observerStatus,
    observerStatusCurrent,
    node,
    nodeCoverage,
    nodeEndpointChange,
    nodePruneEvent,
    nodeProbe,
    ledger,
    ledgerBranch,
    ledgerFork,
    ledgerForkValidation,
    collectorEvent,
    nodeConnectionSession,
    nodeProbeRollupHourly,
    nodeProbeRollupDaily,
    validationRetentionState,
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
        await h.db.delete(equivocationEvidence);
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

    it('rejects contradictory verified manifest rows while allowing partial claims', async () => {
        const masterKey = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
        await h.db.insert(validator).values({ masterKey, firstSeen: new Date() });

        await h.db.insert(manifest).values({
            masterKey,
            seq: 1,
            observedAt: new Date(),
            signingKey: null,
            revoked: false,
            manifestHex: null,
        });
        await expectRejectsWithCode(
            h.db.insert(manifest).values({
                masterKey,
                seq: 2,
                observedAt: new Date(),
                signingKey: null,
                revoked: false,
                manifestHex: 'AA',
            }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(manifest).values({
                masterKey,
                seq: 3,
                observedAt: new Date(),
                signingKey: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
                revoked: true,
                manifestHex: 'BB',
            }),
            '23514',
        );
    });

    it('applies migrations: an empty table is queryable', async () => {
        const rows = await h.db.select().from(validator);
        expect(rows).toEqual([]);
    });

    it('bootstraps the complete fresh-only baseline and both partitioned parents', async () => {
        const result = await h.db.execute(sql`
            select
                to_regclass('public.ledger_branch') is not null as ledger_branch,
                to_regclass('public.ledger_fork_validation') is not null as ledger_fork_validation,
                to_regclass('public.equivocation_evidence') is not null as equivocation_evidence,
                exists (
                    select 1 from pg_views where schemaname = 'public' and viewname = 'ledger'
                ) as ledger_view,
                exists (
                    select 1 from pg_views where schemaname = 'public' and viewname = 'ledger_fork'
                ) as ledger_fork_view,
                to_regclass('public.node_peer_listing') is not null as node_peer_listing,
                to_regclass('public.node_peer_listing_current') is not null as node_peer_listing_current,
                to_regclass('public.node_peer_listing_source_watermark') is not null as node_peer_listing_source_watermark,
                to_regclass('public.validation_retention_state') is not null as validation_retention_state,
                to_regclass('public.validation_rollup_hourly') is not null as validation_rollup_hourly,
                to_regclass('public.validation_rollup_daily') is not null as validation_rollup_daily,
                to_regclass('public.validation_partition_rollup_hourly') is not null
                    as validation_partition_rollup_hourly,
                pg_get_partkeydef('public.validation'::regclass) = 'RANGE (ledger_index)' as validation_partitioned,
                pg_get_partkeydef('public.node_probe'::regclass) = 'RANGE (observed_at)' as node_probe_partitioned,
                not exists (
                    select 1 from information_schema.columns
                    where table_schema = 'public' and table_name = 'amendment_status' and column_name = 'supported'
                ) as amendment_supported_absent,
                exists (
                    select 1 from information_schema.columns
                    where table_schema = 'public' and table_name = 'amendment_status'
                      and column_name = 'majority_at' and is_nullable = 'YES'
                ) as amendment_majority_nullable
        `);

        expect(result.rows).toEqual([
            {
                ledger_branch: true,
                ledger_fork_validation: true,
                equivocation_evidence: true,
                ledger_view: true,
                ledger_fork_view: true,
                node_peer_listing: true,
                node_peer_listing_current: true,
                node_peer_listing_source_watermark: true,
                validation_retention_state: true,
                validation_rollup_hourly: true,
                validation_rollup_daily: true,
                validation_partition_rollup_hourly: true,
                validation_partitioned: true,
                node_probe_partitioned: true,
                amendment_supported_absent: true,
                amendment_majority_nullable: true,
            },
        ]);
    });

    it('enforces corroborated ledger branch values at their valid boundaries', async () => {
        const closeTime = new Date('2026-04-01T00:00:00.000Z');
        const firstCorroboratedAt = new Date('2026-04-01T00:00:02.000Z');
        const canonicalHash = 'A'.repeat(64);
        await h.db.insert(ledgerBranch).values([
            { ledgerIndex: 1, closeTime, ledgerHash: canonicalHash, txnCount: 0, firstCorroboratedAt },
            {
                ledgerIndex: Number.MAX_SAFE_INTEGER,
                closeTime,
                ledgerHash: canonicalHash,
                txnCount: 1,
                firstCorroboratedAt,
            },
        ]);

        for (const ledgerIndex of [0, -1, Number.MAX_SAFE_INTEGER + 1]) {
            await expectRejectsWithCode(
                h.db
                    .insert(ledgerBranch)
                    .values({ ledgerIndex, closeTime, ledgerHash: canonicalHash, txnCount: 0, firstCorroboratedAt }),
                '23514',
            );
        }
        for (const ledgerHash of ['a'.repeat(64), 'A'.repeat(63), `${'A'.repeat(63)}G`]) {
            await expectRejectsWithCode(
                h.db
                    .insert(ledgerBranch)
                    .values({ ledgerIndex: 2, closeTime, ledgerHash, txnCount: 0, firstCorroboratedAt }),
                '23514',
            );
        }
        await expectRejectsWithCode(
            h.db.insert(ledgerBranch).values({
                ledgerIndex: 2,
                closeTime,
                ledgerHash: canonicalHash,
                txnCount: -1,
                firstCorroboratedAt,
            }),
            '23514',
        );
    });

    it('derives singleton and conflicting ledger views from physical branches', async () => {
        const firstCorroboratedAt = new Date('2026-04-01T00:00:02.000Z');
        await h.db.insert(ledgerBranch).values([
            {
                ledgerIndex: 1,
                closeTime: new Date('2026-04-01T00:00:00.000Z'),
                ledgerHash: 'A'.repeat(64),
                txnCount: 1,
                firstCorroboratedAt,
            },
            {
                ledgerIndex: 2,
                closeTime: new Date('2026-04-01T00:00:04.000Z'),
                ledgerHash: 'B'.repeat(64),
                txnCount: 2,
                firstCorroboratedAt,
            },
            {
                ledgerIndex: 2,
                closeTime: new Date('2026-04-01T00:00:05.000Z'),
                ledgerHash: 'C'.repeat(64),
                txnCount: 3,
                firstCorroboratedAt: new Date('2026-04-01T00:00:06.000Z'),
            },
        ]);

        expect(await h.db.select().from(ledger).orderBy(ledger.ledgerIndex)).toEqual([
            {
                ledgerIndex: 1,
                closeTime: new Date('2026-04-01T00:00:00.000Z'),
                ledgerHash: 'A'.repeat(64),
                txnCount: 1,
                firstCorroboratedAt,
                branchCount: 1,
                forkDetected: false,
            },
            {
                ledgerIndex: 2,
                closeTime: null,
                ledgerHash: null,
                txnCount: null,
                firstCorroboratedAt: null,
                branchCount: 2,
                forkDetected: true,
            },
        ]);
        expect(
            (await h.db.select().from(ledgerFork).orderBy(ledgerFork.ledgerHash)).map((row) => ({
                ledgerIndex: row.ledgerIndex,
                ledgerHash: row.ledgerHash,
                branchCount: row.branchCount,
            })),
        ).toEqual([
            { ledgerIndex: 2, ledgerHash: 'B'.repeat(64), branchCount: 2 },
            { ledgerIndex: 2, ledgerHash: 'C'.repeat(64), branchCount: 2 },
        ]);
    });

    it('derives the current UNL views from each publisher newest list, expired or not', async () => {
        const ripple = 'A'.repeat(66);
        const xrplf = 'B'.repeat(66);
        const alpha = 'nHAlphaAlphaAlphaAlphaAlphaAlphaAlphaAlphaAlphaAlphaAlpha';
        const bravo = 'nHBravoBravoBravoBravoBravoBravoBravoBravoBravoBravoBravo';
        const charlie = 'nHCharlieCharlieCharlieCharlieCharlieCharlieCharlieCharli';
        const acceptedAt = new Date('2026-04-01T00:00:00.000Z');
        const expired = new Date('2026-03-01T00:00:00.000Z');
        const live = new Date('2026-05-01T00:00:00.000Z');

        await h.db.insert(publisher).values([{ publisherId: ripple }, { publisherId: xrplf }]);
        await h.db.insert(publisherManifest).values([
            { publisherId: ripple, seq: 1, observedAt: acceptedAt, manifestHex: 'hex' },
            { publisherId: xrplf, seq: 1, observedAt: acceptedAt, manifestHex: 'hex' },
        ]);
        await h.db.insert(validator).values([
            { masterKey: alpha, firstSeen: acceptedAt },
            { masterKey: bravo, firstSeen: acceptedAt },
            { masterKey: charlie, firstSeen: acceptedAt },
        ]);
        const listDefaults = {
            version: 1,
            sourceUri: 'https://example.test/vl',
            effectiveTime: null,
            acceptedAt,
            blob: 'blob',
            blobSha256: 'sha',
            signature: 'sig',
            publisherManifestSeq: 1,
        };
        // The newest ripple list is already expired: the current-list rule still selects it.
        await h.db.insert(unlList).values([
            { ...listDefaults, publisherId: ripple, listSequence: 1, expirationTime: live, blobSha256: 'sha-r1' },
            { ...listDefaults, publisherId: ripple, listSequence: 2, expirationTime: expired, blobSha256: 'sha-r2' },
            { ...listDefaults, publisherId: xrplf, listSequence: 5, expirationTime: live, blobSha256: 'sha-x5' },
            { ...listDefaults, publisherId: xrplf, listSequence: 7, expirationTime: live, blobSha256: 'sha-x7' },
        ]);
        await h.db.insert(unlListEntry).values([
            { publisherId: ripple, listSequence: 1, validatorMasterKey: alpha },
            { publisherId: ripple, listSequence: 2, validatorMasterKey: alpha },
            { publisherId: ripple, listSequence: 2, validatorMasterKey: bravo },
            { publisherId: xrplf, listSequence: 5, validatorMasterKey: charlie },
            { publisherId: xrplf, listSequence: 7, validatorMasterKey: bravo },
            { publisherId: xrplf, listSequence: 7, validatorMasterKey: charlie },
        ]);

        expect(
            (await h.db.select().from(unlListCurrent).orderBy(unlListCurrent.publisherId)).map((row) => ({
                publisherId: row.publisherId,
                listSequence: row.listSequence,
                expirationTime: row.expirationTime,
            })),
        ).toEqual([
            { publisherId: ripple, listSequence: 2, expirationTime: expired },
            { publisherId: xrplf, listSequence: 7, expirationTime: live },
        ]);
        expect(
            (
                await h.db
                    .select()
                    .from(unlListEntryCurrent)
                    .orderBy(unlListEntryCurrent.publisherId, unlListEntryCurrent.validatorMasterKey)
            ).map((row) => ({ publisherId: row.publisherId, validatorMasterKey: row.validatorMasterKey })),
        ).toEqual([
            { publisherId: ripple, validatorMasterKey: alpha },
            { publisherId: ripple, validatorMasterKey: bravo },
            { publisherId: xrplf, validatorMasterKey: bravo },
            { publisherId: xrplf, validatorMasterKey: charlie },
        ]);
        // bravo appears on both current lists but the trusted set is a distinct union.
        expect(await h.db.select().from(unlValidatorCurrent).orderBy(unlValidatorCurrent.validatorMasterKey)).toEqual([
            { validatorMasterKey: alpha },
            { validatorMasterKey: bravo },
            { validatorMasterKey: charlie },
        ]);
    });

    it('derives manifest_current as the highest-sequence manifest, revocations included', async () => {
        const alpha = 'nHAlphaAlphaAlphaAlphaAlphaAlphaAlphaAlphaAlphaAlphaAlpha';
        const bravo = 'nHBravoBravoBravoBravoBravoBravoBravoBravoBravoBravoBravo';
        const observedAt = new Date('2026-04-01T00:00:00.000Z');

        await h.db.insert(validator).values([
            { masterKey: alpha, firstSeen: observedAt },
            { masterKey: bravo, firstSeen: observedAt },
        ]);
        await h.db.insert(manifest).values([
            { masterKey: alpha, seq: 1, observedAt, domain: 'alpha.example', revoked: false },
            { masterKey: alpha, seq: 5, observedAt, domain: 'alpha-new.example', revoked: false },
            { masterKey: bravo, seq: 2, observedAt, domain: 'bravo.example', revoked: false },
            { masterKey: bravo, seq: 4294967295, observedAt, signingKey: null, domain: null, revoked: true },
        ]);

        expect(
            (await h.db.select().from(manifestCurrent).orderBy(manifestCurrent.masterKey)).map((row) => ({
                masterKey: row.masterKey,
                seq: row.seq,
                domain: row.domain,
                revoked: row.revoked,
            })),
        ).toEqual([
            { masterKey: alpha, seq: 5, domain: 'alpha-new.example', revoked: false },
            { masterKey: bravo, seq: 4294967295, domain: null, revoked: true },
        ]);
    });

    it('derives current amendment status by newest change and current votes by highest flag ledger', async () => {
        const cure = 'C'.repeat(64);
        const dawn = 'D'.repeat(64);
        const alpha = 'nHAlphaAlphaAlphaAlphaAlphaAlphaAlphaAlphaAlphaAlphaAlpha';
        const t1 = new Date('2026-04-01T00:00:00.000Z');
        const t2 = new Date('2026-04-02T00:00:00.000Z');
        const t3 = new Date('2026-04-03T00:00:00.000Z');

        await h.db.insert(amendment).values([{ amendmentId: cure }, { amendmentId: dawn }]);
        await h.db.insert(amendmentStatus).values([
            { amendmentId: cure, changedAt: t1, enabled: false, majorityAt: null },
            { amendmentId: cure, changedAt: t2, enabled: false, majorityAt: t2 },
            { amendmentId: cure, changedAt: t3, enabled: true, majorityAt: t2 },
            { amendmentId: dawn, changedAt: t1, enabled: false, majorityAt: null },
        ]);
        await h.db.insert(validator).values({ masterKey: alpha, firstSeen: t1 });
        // The newer ballot has an older changed_at on purpose: the current ballot is the one from
        // the highest flag ledger, not the most recently written row.
        await h.db.insert(amendmentVote).values([
            { validatorMasterKey: alpha, flagLedgerIndex: 100, changedAt: t2 },
            { validatorMasterKey: alpha, flagLedgerIndex: 200, changedAt: t1 },
        ]);

        expect(await h.db.select().from(amendmentStatusCurrent).orderBy(amendmentStatusCurrent.amendmentId)).toEqual([
            { amendmentId: cure, changedAt: t3, enabled: true, majorityAt: t2 },
            { amendmentId: dawn, changedAt: t1, enabled: false, majorityAt: null },
        ]);
        expect(await h.db.select().from(amendmentVoteCurrent)).toEqual([
            { validatorMasterKey: alpha, flagLedgerIndex: 200, changedAt: t1 },
        ]);
    });

    it('derives observer_status_current as only the newest heartbeat row', async () => {
        const older = new Date('2026-04-01T00:00:00.000Z');
        const newer = new Date('2026-04-01T00:00:30.000Z');
        await h.db.insert(observerStatus).values([
            { observedAt: older, connectedNodes: 5 },
            { observedAt: newer, connectedNodes: 12 },
        ]);

        const rows = await h.db.select().from(observerStatusCurrent);
        expect(rows).toHaveLength(1);
        expect(rows[0]).toMatchObject({ observedAt: newer, connectedNodes: 12 });
    });

    it('enforces raw-validation constraints on sparse fork evidence', async () => {
        const observedAt = new Date('2026-04-01T00:00:00.000Z');
        const masterKey = 'FORK_VALIDATION_MASTER';
        await h.db.insert(validator).values({ masterKey, firstSeen: observedAt });
        await h.db.insert(ledgerForkValidation).values({
            validatorMasterKey: masterKey,
            ledgerIndex: 1,
            ledgerHash: 'A'.repeat(64),
            status: 'full',
            signingTime: null,
            arrivalTime: observedAt,
        });

        await expectRejectsWithCode(
            h.db.insert(ledgerForkValidation).values({
                validatorMasterKey: masterKey,
                ledgerIndex: 0,
                ledgerHash: 'A'.repeat(64),
                status: 'full',
                signingTime: null,
                arrivalTime: observedAt,
            }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(ledgerForkValidation).values({
                validatorMasterKey: masterKey,
                ledgerIndex: 2,
                ledgerHash: 'invalid',
                status: 'full',
                signingTime: null,
                arrivalTime: observedAt,
            }),
            '23514',
        );
    });

    it('enforces permanent equivocation evidence pair constraints and indexes', async () => {
        const observedAt = new Date('2026-04-01T00:00:00.000Z');
        const masterKey = 'EQUIVOCATION_EVIDENCE_MASTER';
        const lowerHash = 'A'.repeat(64);
        const upperHash = 'B'.repeat(64);
        const valid = {
            validatorMasterKey: masterKey,
            ledgerIndex: 1,
            lowerHash,
            upperHash,
            lowerSigningTime: null,
            lowerArrivalTime: observedAt,
            upperSigningTime: null,
            upperArrivalTime: new Date('2026-04-01T00:00:01.000Z'),
        };
        await h.db.insert(validator).values({ masterKey, firstSeen: observedAt });
        await h.db.insert(equivocationEvidence).values(valid);

        await expectRejectsWithCode(h.db.insert(equivocationEvidence).values(valid), '23505');
        for (const values of [
            { ...valid, ledgerIndex: 0 },
            { ...valid, ledgerIndex: 2, lowerHash: 'invalid' },
            { ...valid, ledgerIndex: 3, upperHash: 'invalid' },
            { ...valid, ledgerIndex: 4, lowerHash: upperHash, upperHash: lowerHash },
            { ...valid, ledgerIndex: 5, lowerHash, upperHash: lowerHash },
        ]) {
            await expectRejectsWithCode(h.db.insert(equivocationEvidence).values(values), '23514');
        }
        await expectRejectsWithCode(
            h.db.insert(equivocationEvidence).values({
                ...valid,
                validatorMasterKey: 'UNKNOWN_EQUIVOCATION_VALIDATOR',
                ledgerIndex: 6,
            }),
            '23503',
        );
        await expectRejectsWithCode(
            h.db.insert(equivocationEvidence).values({
                ...valid,
                ledgerIndex: 7,
                lowerArrivalTime: null as unknown as Date,
            }),
            '23502',
        );

        expect(
            await h.db.execute(sql`
                select
                    exists (
                        select 1 from pg_indexes
                        where schemaname = 'public' and tablename = 'equivocation_evidence'
                          and indexname = 'equivocation_evidence_ledger_brin'
                          and indexdef like '%USING brin%'
                    ) as ledger_brin,
                    pg_get_constraintdef(oid) like '%COLLATE "C"%'
                        as c_collated_hash_order
                from pg_constraint
                where conname = 'equivocation_evidence_hash_order'
            `),
        ).toMatchObject({ rows: [{ ledger_brin: true, c_collated_hash_order: true }] });
    });

    it('rejects invalid ledger primitives in independent observation tables', async () => {
        const observedAt = new Date('2026-04-01T00:00:00.000Z');
        const canonicalHash = 'A'.repeat(64);
        const amendmentId = 'B'.repeat(64);
        await h.db.insert(validator).values({ masterKey: 'LEDGER_PRIMITIVE_VALIDATOR', firstSeen: observedAt });
        await h.db.insert(amendment).values({ amendmentId });
        await ensureValidationPartition(h.db, 100);

        await h.db.insert(validation).values({
            validatorMasterKey: 'LEDGER_PRIMITIVE_VALIDATOR',
            ledgerIndex: 100,
            ledgerHash: canonicalHash,
            status: 'full',
            arrivalTime: observedAt,
        });
        await expectRejectsWithCode(
            h.db.insert(validation).values({
                validatorMasterKey: 'LEDGER_PRIMITIVE_VALIDATOR',
                ledgerIndex: 0,
                ledgerHash: canonicalHash,
                status: 'full',
                arrivalTime: observedAt,
            }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(validation).values({
                validatorMasterKey: 'LEDGER_PRIMITIVE_VALIDATOR',
                ledgerIndex: 101,
                ledgerHash: 'invalid',
                status: 'full',
                arrivalTime: observedAt,
            }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(validatorStatus).values({
                masterKey: 'LEDGER_PRIMITIVE_VALIDATOR',
                changedAt: observedAt,
                version: '2.0.0',
                flagLedgerIndex: 0,
            }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(amendmentVote).values({
                validatorMasterKey: 'LEDGER_PRIMITIVE_VALIDATOR',
                changedAt: observedAt,
                flagLedgerIndex: Number.MAX_SAFE_INTEGER + 1,
            }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(negativeUnl).values({
                validatorMasterKey: 'LEDGER_PRIMITIVE_VALIDATOR',
                disabledFromIndex: 0,
            }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(collectorEvent).values({ observedAt, kind: 'test', ledgerIndex: -1 }),
            '23514',
        );
    });

    it('rejects a validation for an unknown validator (anchor-first contract)', async () => {
        await ensureValidationPartition(h.db, 100);
        await expectRejectsWithCode(
            h.db.insert(validation).values({
                validatorMasterKey: 'UNKNOWN',
                ledgerIndex: 100,
                ledgerHash: 'A'.repeat(64),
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
                ledgerHash: 'A'.repeat(64),
                status: 'full',
                arrivalTime: new Date(),
            },
            {
                validatorMasterKey: 'V3',
                ledgerIndex: 42,
                ledgerHash: 'B'.repeat(64),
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
            ledgerHash: 'A'.repeat(64),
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
                ledgerHash: 'A'.repeat(64),
                status: 'ful' as 'full',
                arrivalTime: new Date(),
            }),
            '23514',
        );
    });

    it('rejects a validation_rollup_hourly row with a negative count (validation_rollup_hourly_counts_nonneg)', async () => {
        // Rollup rows carry a FK to validator(master_key), so the anchor must exist for the row to
        // reach the CHECK rather than fail on the FK. Rollup tables are not partitioned, so no
        // partition setup is needed. Every count is notNull, so all 15 are supplied and only one is
        // driven negative to trip the backstop.
        await h.db.insert(validator).values({ masterKey: 'V9', firstSeen: new Date() }).onConflictDoNothing();
        await expectRejectsWithCode(
            h.db.insert(validationRollupHourly).values({
                validatorMasterKey: 'V9',
                hourStart: new Date('2026-04-01T00:00:00.000Z'),
                opportunityCount: -1,
                signedInWindow: 0,
                fullInWindowObserved: 0,
                lateFullOnly: 0,
                partialOnly: 0,
                confirmedFullObserved: 0,
                unconfirmedFullObserved: 0,
                validationObserved: 0,
                arrLt500ms: 0,
                arrLt1s: 0,
                arrLt2s: 0,
                arrLt4s: 0,
                arrLt8s: 0,
                arrLt30s: 0,
                arrGte30s: 0,
            }),
            '23514', // check_violation (validation_rollup_hourly_counts_nonneg)
        );
    });

    it('accepts zero-opportunity observations and rejects inconsistent rollup classifications', async () => {
        await h.db.insert(validator).values({ masterKey: 'V10', firstSeen: new Date() }).onConflictDoNothing();
        const hourlyBase: typeof validationRollupHourly.$inferInsert = {
            validatorMasterKey: 'V10',
            hourStart: new Date('2026-04-01T00:00:00.000Z'),
            opportunityCount: 1,
            signedInWindow: 0,
            fullInWindowObserved: 0,
            lateFullOnly: 0,
            partialOnly: 0,
            confirmedFullObserved: 0,
            unconfirmedFullObserved: 0,
            validationObserved: 0,
            arrLt500ms: 0,
            arrLt1s: 0,
            arrLt2s: 0,
            arrLt4s: 0,
            arrLt8s: 0,
            arrLt30s: 0,
            arrGte30s: 0,
        };
        const dailyBase: typeof validationRollupDaily.$inferInsert = {
            validatorMasterKey: hourlyBase.validatorMasterKey,
            dayStart: new Date('2026-04-01T00:00:00.000Z'),
            opportunityCount: hourlyBase.opportunityCount,
            signedInWindow: hourlyBase.signedInWindow,
            fullInWindowObserved: hourlyBase.fullInWindowObserved,
            lateFullOnly: hourlyBase.lateFullOnly,
            partialOnly: hourlyBase.partialOnly,
            confirmedFullObserved: hourlyBase.confirmedFullObserved,
            unconfirmedFullObserved: hourlyBase.unconfirmedFullObserved,
            validationObserved: hourlyBase.validationObserved,
            arrLt500ms: hourlyBase.arrLt500ms,
            arrLt1s: hourlyBase.arrLt1s,
            arrLt2s: hourlyBase.arrLt2s,
            arrLt4s: hourlyBase.arrLt4s,
            arrLt8s: hourlyBase.arrLt8s,
            arrLt30s: hourlyBase.arrLt30s,
            arrGte30s: hourlyBase.arrGte30s,
        };
        const partitionBase: typeof validationPartitionRollupHourly.$inferInsert = {
            ...hourlyBase,
            partitionStart: 512,
        };

        for (const impossible of [
            { opportunityCount: -1 },
            { partialOnly: 1, validationObserved: 0 },
            { validationObserved: 1 },
            { partialOnly: 1, unconfirmedFullObserved: 1, validationObserved: 1 },
            {
                opportunityCount: 0,
                signedInWindow: 1,
                fullInWindowObserved: 1,
                confirmedFullObserved: 1,
                validationObserved: 1,
                arrLt500ms: 1,
            },
            { signedInWindow: 1 },
            { confirmedFullObserved: 1, validationObserved: 1, arrLt500ms: 1 },
            { fullInWindowObserved: 1, confirmedFullObserved: 1, validationObserved: 1 },
        ]) {
            await expectRejectsWithCode(
                h.db.insert(validationRollupHourly).values({ ...hourlyBase, ...impossible }),
                '23514',
            );
            await expectRejectsWithCode(
                h.db.insert(validationRollupDaily).values({ ...dailyBase, ...impossible }),
                '23514',
            );
            await expectRejectsWithCode(
                h.db.insert(validationPartitionRollupHourly).values({ ...partitionBase, ...impossible }),
                '23514',
            );
        }

        const observedWithoutOpportunity = {
            opportunityCount: 0,
            signedInWindow: 0,
            fullInWindowObserved: 1,
            lateFullOnly: 0,
            partialOnly: 0,
            confirmedFullObserved: 1,
            unconfirmedFullObserved: 0,
            validationObserved: 1,
            arrLt500ms: 1,
            arrLt1s: 0,
            arrLt2s: 0,
            arrLt4s: 0,
            arrLt8s: 0,
            arrLt30s: 0,
            arrGte30s: 0,
        };
        await h.db.insert(validationRollupHourly).values({
            ...hourlyBase,
            ...observedWithoutOpportunity,
        });
        await h.db.insert(validationRollupDaily).values({
            ...dailyBase,
            ...observedWithoutOpportunity,
        });
        const contribution = {
            ...partitionBase,
            ...observedWithoutOpportunity,
        };
        await h.db.insert(validationPartitionRollupHourly).values(contribution);
        await expectRejectsWithCode(h.db.insert(validationPartitionRollupHourly).values(contribution), '23505');
        for (const partitionStart of [-1, Number.MAX_SAFE_INTEGER + 1]) {
            await expectRejectsWithCode(
                h.db.insert(validationPartitionRollupHourly).values({
                    ...partitionBase,
                    partitionStart,
                    hourStart: new Date('2026-04-01T01:00:00.000Z'),
                }),
                '23514',
            );
        }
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

    it('allows unknown and nonnegative crawl discovery counts but rejects negative counts', async () => {
        const startedAt = new Date('2026-04-01T00:00:00.000Z');
        const finishedAt = new Date('2026-04-01T00:01:00.000Z');
        await h.db
            .insert(crawlRun)
            .values([
                { startedAt, finishedAt, result: 'interrupted', nodesDiscovered: null },
                { startedAt, finishedAt, result: 'success', nodesDiscovered: 0 },
                { startedAt, finishedAt, result: 'success', nodesDiscovered: 42 },
                { startedAt },
            ]);

        await expectRejectsWithCode(
            h.db.insert(crawlRun).values({
                startedAt,
                finishedAt,
                result: 'error',
                nodesDiscovered: -1,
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

    it('accepts only domain node connection close reasons', async () => {
        const openedAt = new Date('2026-04-01T00:00:00.000Z');
        const closedAt = new Date('2026-04-01T00:01:00.000Z');
        const closeReasons = [
            'close',
            'error',
            'observer_shutdown',
            'observer_restart',
            'superseded',
            'stale',
        ] as const;
        await h.db
            .insert(node)
            .values(closeReasons.map((reason) => ({ publicKey: `CONNECTION_${reason}`, firstSeen: openedAt })));
        await h.db.insert(nodeConnectionSession).values(
            closeReasons.map((reason) => ({
                nodePublicKey: `CONNECTION_${reason}`,
                endpointUrl: 'wss://example.test',
                openedAt,
                closedAt,
                closeReason: reason,
            })),
        );
        await h.db.insert(node).values({ publicKey: 'CONNECTION_OPEN', firstSeen: openedAt });
        await h.db.insert(nodeConnectionSession).values({
            nodePublicKey: 'CONNECTION_OPEN',
            endpointUrl: 'wss://example.test',
            openedAt,
        });

        await h.db.insert(node).values({ publicKey: 'CONNECTION_INVALID', firstSeen: openedAt });
        await expectRejectsWithCode(
            h.db.insert(nodeConnectionSession).values({
                nodePublicKey: 'CONNECTION_INVALID',
                endpointUrl: 'wss://example.test',
                openedAt,
                closedAt,
                // Off-vocabulary literal: the column is now typed to NodeConnectionCloseReason, so a raw
                // sql value reaches the CHECK constraint rather than being rejected at compile time.
                closeReason: sql`'done'`,
            }),
            '23514',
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

    it('rejects a second validator_status for the same (master_key, flag_ledger_index)', async () => {
        await h.db.insert(validator).values({ masterKey: 'V7', firstSeen: new Date() }).onConflictDoNothing();
        await h.db.insert(validatorStatus).values({
            masterKey: 'V7',
            changedAt: new Date('2026-04-01T00:00:00.000Z'),
            version: '2.0.0',
            flagLedgerIndex: 100,
        });
        await expectRejectsWithCode(
            h.db.insert(validatorStatus).values({
                masterKey: 'V7',
                changedAt: new Date('2026-04-01T00:01:00.000Z'),
                version: '2.1.0',
                flagLedgerIndex: 100,
            }),
            '23505', // unique_violation (validator_status primary key on master_key, flag_ledger_index)
        );
    });

    it('rejects a null amendment status', async () => {
        const amendmentId = 'A'.repeat(64);
        await h.db.insert(amendment).values({ amendmentId });
        await expectRejectsWithCode(
            h.db.execute(sql`
                insert into amendment_status (amendment_id, changed_at, enabled)
                values (${amendmentId}, ${new Date('2026-04-01T00:00:00.000Z')}, null)
            `),
            '23502',
        );
    });

    it('rejects a second amendment_vote header for the same (validator_master_key, flag_ledger_index)', async () => {
        await h.db.insert(validator).values({ masterKey: 'V8', firstSeen: new Date() }).onConflictDoNothing();
        await h.db.insert(amendmentVote).values({
            validatorMasterKey: 'V8',
            flagLedgerIndex: 100,
            changedAt: new Date('2026-04-01T00:00:00.000Z'),
        });
        await expectRejectsWithCode(
            h.db.insert(amendmentVote).values({
                validatorMasterKey: 'V8',
                flagLedgerIndex: 100,
                changedAt: new Date('2026-04-01T00:01:00.000Z'),
            }),
            '23505', // unique_violation (amendment_vote primary key on validator_master_key, flag_ledger_index)
        );
    });

    it('ties an amendment_vote_entry to its header and rejects a duplicate yes vote', async () => {
        const amendmentId = 'A'.repeat(64);
        await h.db.insert(validator).values({ masterKey: 'V8B', firstSeen: new Date() }).onConflictDoNothing();
        await h.db.insert(amendment).values({ amendmentId }).onConflictDoNothing();
        // An entry with no parent vote set header violates the composite foreign key.
        await expectRejectsWithCode(
            h.db.insert(amendmentVoteEntry).values({ validatorMasterKey: 'V8B', flagLedgerIndex: 100, amendmentId }),
            '23503', // foreign_key_violation (no parent amendment_vote header)
        );
        await h.db.insert(amendmentVote).values({
            validatorMasterKey: 'V8B',
            flagLedgerIndex: 100,
            changedAt: new Date('2026-04-01T00:00:00.000Z'),
        });
        await h.db.insert(amendmentVoteEntry).values({ validatorMasterKey: 'V8B', flagLedgerIndex: 100, amendmentId });
        // Presence is a yes. A second identical yes conflicts on the entry primary key.
        await expectRejectsWithCode(
            h.db.insert(amendmentVoteEntry).values({ validatorMasterKey: 'V8B', flagLedgerIndex: 100, amendmentId }),
            '23505', // unique_violation (amendment_vote_entry primary key)
        );
    });

    it('keeps Negative UNL close timestamps consistent with interval lifecycle', async () => {
        const disabledAt = new Date('2026-04-01T00:00:00.000Z');
        await h.db.insert(validator).values([
            { masterKey: 'NEGATIVE_UNL_OPEN', firstSeen: disabledAt },
            { masterKey: 'NEGATIVE_UNL_CLOSED', firstSeen: disabledAt },
            { masterKey: 'NEGATIVE_UNL_GAP', firstSeen: disabledAt },
            { masterKey: 'NEGATIVE_UNL_INVALID', firstSeen: disabledAt },
        ]);
        await h.db.insert(negativeUnl).values([
            { validatorMasterKey: 'NEGATIVE_UNL_OPEN', disabledFromIndex: 100 },
            {
                validatorMasterKey: 'NEGATIVE_UNL_CLOSED',
                disabledFromIndex: 100,
                disabledToIndex: 200,
                disabledToTime: new Date('2026-04-01T00:01:00.000Z'),
            },
            { validatorMasterKey: 'NEGATIVE_UNL_GAP', disabledFromIndex: 100, disabledToIndex: 200 },
        ]);

        await expectRejectsWithCode(
            h.db.insert(negativeUnl).values({
                validatorMasterKey: 'NEGATIVE_UNL_INVALID',
                disabledFromIndex: 100,
                disabledToTime: new Date('2026-04-01T00:01:00.000Z'),
            }),
            '23514',
        );
    });

    it('rejects a backwards negative_unl interval (disabled_to < disabled_from)', async () => {
        await h.db.insert(validator).values({ masterKey: 'V4', firstSeen: new Date() }).onConflictDoNothing();
        await expectRejectsWithCode(
            h.db.insert(negativeUnl).values({ validatorMasterKey: 'V4', disabledFromIndex: 300, disabledToIndex: 200 }),
            '23514', // check_violation (negative_unl_interval_order)
        );
    });

    it('rejects incoherent blobless manifest claims (manifest_sequence_shape)', async () => {
        await h.db.insert(validator).values({ masterKey: 'V6', firstSeen: new Date() }).onConflictDoNothing();
        for (const values of [
            { seq: 1, revoked: true },
            { seq: 4294967295, revoked: false },
            { seq: -1, revoked: false },
            { seq: 4294967296, revoked: false },
        ]) {
            await expectRejectsWithCode(
                h.db.insert(manifest).values({
                    masterKey: 'V6',
                    observedAt: new Date(),
                    ...values,
                }),
                '23514',
            );
        }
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

    it('rejects node probe results outside the known set', async () => {
        const observedAt = new Date('2026-04-01T00:00:00.000Z');
        await h.db.insert(node).values({ publicKey: 'PROBE_NODE_1', firstSeen: observedAt });
        await ensureProbePartition(h.db, observedAt);

        await expectRejectsWithCode(
            h.db.insert(nodeProbe).values({
                nodePublicKey: 'PROBE_NODE_1',
                observedAt,
                // Off-vocabulary literal: the column is now typed to ProbeResult, so a raw sql value
                // reaches the CHECK constraint rather than being rejected at compile time.
                result: sql`'unknown'`,
                rttMs: null,
            }),
            '23514',
        );
    });

    it('rejects success without RTT and failure with RTT', async () => {
        const successAt = new Date('2026-04-01T00:00:00.000Z');
        const failureAt = new Date('2026-04-01T00:00:01.000Z');
        await h.db.insert(node).values({ publicKey: 'PROBE_NODE_2', firstSeen: successAt });
        await ensureProbePartition(h.db, successAt);

        await expectRejectsWithCode(
            h.db.insert(nodeProbe).values({
                nodePublicKey: 'PROBE_NODE_2',
                observedAt: successAt,
                result: 'success',
                rttMs: null,
            }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(nodeProbe).values({
                nodePublicKey: 'PROBE_NODE_2',
                observedAt: failureAt,
                result: 'timeout',
                rttMs: 1,
            }),
            '23514',
        );
    });

    it('accepts valid success and failure probe rows', async () => {
        const successAt = new Date('2026-04-01T00:00:00.000Z');
        const failureAt = new Date('2026-04-01T00:00:01.000Z');
        await h.db.insert(node).values({ publicKey: 'PROBE_NODE_3', firstSeen: successAt });
        await ensureProbePartition(h.db, successAt);

        await h.db.insert(nodeProbe).values([
            { nodePublicKey: 'PROBE_NODE_3', observedAt: successAt, result: 'success', rttMs: 0 },
            { nodePublicKey: 'PROBE_NODE_3', observedAt: failureAt, result: 'timeout', rttMs: null },
        ]);
        expect(await h.db.select().from(nodeProbe)).toHaveLength(2);
    });

    it('keeps hourly and daily probe rollup success totals consistent', async () => {
        const nodePublicKey = 'PROBE_ROLLUP_NODE';
        await h.db.insert(node).values({ publicKey: nodePublicKey, firstSeen: new Date('2026-04-01T00:00:00.000Z') });
        const counts = {
            rttLt10ms: 1,
            rttLt25ms: 0,
            rttLt50ms: 0,
            rttLt100ms: 0,
            rttLt250ms: 0,
            rttLt500ms: 0,
            rttLt1s: 0,
            rttGte1s: 0,
            sumRttMs: 0,
            successCount: 1,
            timeoutCount: 0,
            connectFailedCount: 0,
            handshakeFailedCount: 0,
            identityMismatchCount: 0,
        };
        await h.db.insert(nodeProbeRollupHourly).values({
            nodePublicKey,
            hourStart: new Date('2026-04-01T00:00:00.000Z'),
            ...counts,
        });
        await h.db.insert(nodeProbeRollupDaily).values({
            nodePublicKey,
            dayStart: new Date('2026-04-01T00:00:00.000Z'),
            ...counts,
        });
        await h.db.insert(nodeProbeRollupHourly).values({
            nodePublicKey,
            hourStart: new Date('2026-04-01T01:00:00.000Z'),
            ...counts,
            rttLt10ms: 0,
            successCount: 0,
            sumRttMs: 0,
        });

        await expectRejectsWithCode(
            h.db.insert(nodeProbeRollupHourly).values({
                nodePublicKey,
                hourStart: new Date('2026-04-01T02:00:00.000Z'),
                ...counts,
                successCount: 2,
            }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(nodeProbeRollupDaily).values({
                nodePublicKey,
                dayStart: new Date('2026-04-02T00:00:00.000Z'),
                ...counts,
                rttLt25ms: 1,
            }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(nodeProbeRollupHourly).values({
                nodePublicKey,
                hourStart: new Date('2026-04-01T03:00:00.000Z'),
                ...counts,
                rttLt10ms: 0,
                successCount: 0,
                sumRttMs: 1,
            }),
            '23514',
        );
    });

    it('upgrades a frozen baseline with a nonzero raw floor through the compaction migration', async () => {
        const upgrade = await startTestDb({ applyMigrations: false });
        try {
            await applyTestMigrations(upgrade.db, 0);
            await upgrade.db.execute(sql`
                update validation_retention_state
                set raw_floor_ledger_index = 1024
            `);
            expect(
                await upgrade.db.execute(sql`
                    select raw_floor_ledger_index::float8 as raw_floor_ledger_index
                    from validation_retention_state
                `),
            ).toMatchObject({ rows: [{ raw_floor_ledger_index: 1024 }] });

            await applyTestMigrations(upgrade.db);

            expect(await upgrade.db.select().from(validationRetentionState)).toEqual([
                expect.objectContaining({
                    rawFloorLedgerIndex: 1024,
                    classifiedFloorLedgerIndex: 1024,
                }),
            ]);
            await expectRejectsWithCode(
                upgrade.db.execute(sql`
                    update validation_retention_state
                    set classified_floor_ledger_index = 512
                `),
                '23514',
            );
            expect(
                await upgrade.db.execute(sql`
                    select convalidated
                    from pg_constraint
                    where conname = 'validation_retention_state_floor_order'
                `),
            ).toMatchObject({ rows: [{ convalidated: true }] });
        } finally {
            await upgrade.stop();
        }
    }, 120_000);

    it('upgrades migration 0001 rows with nullable majority and a queryable evidence table', async () => {
        const upgrade = await startTestDb({ applyMigrations: false });
        try {
            await applyTestMigrations(upgrade.db, 1);
            const amendmentId = 'C'.repeat(64);
            const changedAt = new Date('2026-04-01T00:00:00.000Z');
            await upgrade.db.insert(amendment).values({ amendmentId, name: 'Legacy Amendment' });
            await upgrade.db.execute(sql`
                insert into amendment_status (amendment_id, changed_at, enabled)
                values (${amendmentId}, ${changedAt}, false)
            `);

            await applyTestMigrations(upgrade.db);

            expect(await upgrade.db.select().from(amendmentStatus)).toEqual([
                { amendmentId, changedAt, enabled: false, majorityAt: null },
            ]);
            expect(await upgrade.db.select().from(equivocationEvidence)).toEqual([]);
        } finally {
            await upgrade.stop();
        }
    }, 120_000);

    it('enforces validation retention floor ordering, safe bounds, and UTC-hour cursors', async () => {
        await h.db.insert(validationRetentionState).values({ rawFloorLedgerIndex: 0 });
        await h.db.delete(validationRetentionState);
        await h.db.insert(validationRetentionState).values({
            rawFloorLedgerIndex: Number.MAX_SAFE_INTEGER,
            classifiedFloorLedgerIndex: Number.MAX_SAFE_INTEGER,
            nextRollupHourStart: new Date('2026-04-01T01:00:00.000Z'),
            initialRollupHourStart: new Date('2026-04-01T00:00:00.000Z'),
        });
        await h.db.delete(validationRetentionState);

        for (const values of [
            { rawFloorLedgerIndex: -1, classifiedFloorLedgerIndex: 0 },
            {
                rawFloorLedgerIndex: Number.MAX_SAFE_INTEGER + 1,
                classifiedFloorLedgerIndex: Number.MAX_SAFE_INTEGER + 1,
            },
            { rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: -1 },
            { rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: Number.MAX_SAFE_INTEGER + 1 },
            { rawFloorLedgerIndex: 513, classifiedFloorLedgerIndex: 512 },
            { nextRollupHourStart: new Date('2026-04-01T01:00:00.001Z') },
            { initialRollupHourStart: new Date('2026-04-01T00:01:00.000Z') },
        ]) {
            await expectRejectsWithCode(h.db.insert(validationRetentionState).values(values), '23514');
        }
    });

    it('accepts one full current coverage row per node and rejects a second row for the same key', async () => {
        await h.db.insert(node).values({ publicKey: 'N3', firstSeen: new Date() }).onConflictDoNothing();
        await h.db.insert(nodeCoverage).values({
            nodePublicKey: 'N3',
            oldestLedger: 100,
            ledgerRanges: 3,
            newestLedger: 500,
            ledgerCount: 400,
            lastObservedAt: new Date('2026-04-01T00:05:00.000Z'),
        });
        const rows = await h.db.select().from(nodeCoverage).where(eq(nodeCoverage.nodePublicKey, 'N3'));
        expect(rows).toHaveLength(1);
        // One current row per node: node_public_key is the whole primary key, so a second insert conflicts.
        await expectRejectsWithCode(
            h.db.insert(nodeCoverage).values({
                nodePublicKey: 'N3',
                oldestLedger: 200,
                ledgerRanges: 1,
                newestLedger: 600,
                ledgerCount: 401,
                lastObservedAt: new Date('2026-04-01T00:06:00.000Z'),
            }),
            '23505', // unique_violation (node_coverage primary key)
        );
    });

    it('constrains node coverage ledger indexes to positive safe integers', async () => {
        const observedAt = new Date('2026-04-01T00:00:00.000Z');
        await h.db
            .insert(node)
            .values([
                { publicKey: 'COVERAGE_VALID', firstSeen: observedAt },
                ...[
                    'OLDEST_ZERO',
                    'OLDEST_NEGATIVE',
                    'OLDEST_UNSAFE',
                    'NEWEST_ZERO',
                    'NEWEST_NEGATIVE',
                    'NEWEST_UNSAFE',
                ].map((suffix) => ({ publicKey: `COVERAGE_${suffix}`, firstSeen: observedAt })),
            ]);
        await h.db.insert(nodeCoverage).values({
            nodePublicKey: 'COVERAGE_VALID',
            oldestLedger: 1,
            ledgerRanges: 1,
            newestLedger: Number.MAX_SAFE_INTEGER,
            ledgerCount: 1,
            lastObservedAt: observedAt,
        });

        for (const [suffix, column, value] of [
            ['OLDEST_ZERO', 'oldestLedger', 0],
            ['OLDEST_NEGATIVE', 'oldestLedger', -1],
            ['OLDEST_UNSAFE', 'oldestLedger', Number.MAX_SAFE_INTEGER + 1],
            ['NEWEST_ZERO', 'newestLedger', 0],
            ['NEWEST_NEGATIVE', 'newestLedger', -1],
            ['NEWEST_UNSAFE', 'newestLedger', Number.MAX_SAFE_INTEGER + 1],
        ] as const) {
            await expectRejectsWithCode(
                h.db.insert(nodeCoverage).values({
                    nodePublicKey: `COVERAGE_${suffix}`,
                    oldestLedger: column === 'oldestLedger' ? value : 1,
                    ledgerRanges: 1,
                    newestLedger: column === 'newestLedger' ? value : 100,
                    ledgerCount: 1,
                    lastObservedAt: observedAt,
                }),
                '23514',
            );
        }
    });

    it('enforces node_prune_event as a strict decrease with non-negative safe counts and a positive oldest', async () => {
        const observedAt = new Date('2026-04-01T00:00:00.000Z');
        const later = new Date('2026-04-01T00:01:00.000Z');
        await h.db.insert(node).values({ publicKey: 'PRUNE_NODE', firstSeen: observedAt }).onConflictDoNothing();
        await h.db.insert(nodePruneEvent).values({
            nodePublicKey: 'PRUNE_NODE',
            observedAt,
            previousLedgerCount: 100,
            newLedgerCount: 80,
            oldestLedger: 120,
        });
        // One event per (node, observed_at): a second at the same instant conflicts on the primary key.
        await expectRejectsWithCode(
            h.db.insert(nodePruneEvent).values({
                nodePublicKey: 'PRUNE_NODE',
                observedAt,
                previousLedgerCount: 80,
                newLedgerCount: 70,
                oldestLedger: 130,
            }),
            '23505',
        );
        // new_ledger_count >= previous_ledger_count is not a prune (node_prune_event_count_decrease).
        await expectRejectsWithCode(
            h.db.insert(nodePruneEvent).values({
                nodePublicKey: 'PRUNE_NODE',
                observedAt: later,
                previousLedgerCount: 80,
                newLedgerCount: 80,
                oldestLedger: 120,
            }),
            '23514',
        );
        // A negative count is rejected (node_prune_event_counts_safe_nonneg).
        await expectRejectsWithCode(
            h.db.insert(nodePruneEvent).values({
                nodePublicKey: 'PRUNE_NODE',
                observedAt: later,
                previousLedgerCount: 100,
                newLedgerCount: -1,
                oldestLedger: 120,
            }),
            '23514',
        );
        // A non-positive oldest ledger is rejected (node_prune_event_oldest_ledger_safe_positive).
        await expectRejectsWithCode(
            h.db.insert(nodePruneEvent).values({
                nodePublicKey: 'PRUNE_NODE',
                observedAt: later,
                previousLedgerCount: 100,
                newLedgerCount: 80,
                oldestLedger: 0,
            }),
            '23514',
        );
    });

    it('enforces node_endpoint_change port ranges, a real move, and one row per (node, changed_at)', async () => {
        const changedAt = new Date('2026-04-01T00:00:00.000Z');
        const later = new Date('2026-04-01T00:01:00.000Z');
        await h.db
            .insert(node)
            .values({ publicKey: 'ENDPOINT_CHANGE_NODE', firstSeen: changedAt })
            .onConflictDoNothing();
        await h.db.insert(nodeEndpointChange).values({
            nodePublicKey: 'ENDPOINT_CHANGE_NODE',
            changedAt,
            previousIp: '1.1.1.1',
            previousPeerPort: 2459,
            newIp: '2.2.2.2',
            newPeerPort: 2459,
        });
        // One row per (node, changed_at): a second at the same instant conflicts on the primary key.
        await expectRejectsWithCode(
            h.db.insert(nodeEndpointChange).values({
                nodePublicKey: 'ENDPOINT_CHANGE_NODE',
                changedAt,
                previousIp: '2.2.2.2',
                previousPeerPort: 2459,
                newIp: '3.3.3.3',
                newPeerPort: 2459,
            }),
            '23505',
        );
        // A no-op (previous equals new) is rejected (node_endpoint_change_actual_change).
        await expectRejectsWithCode(
            h.db.insert(nodeEndpointChange).values({
                nodePublicKey: 'ENDPOINT_CHANGE_NODE',
                changedAt: later,
                previousIp: '2.2.2.2',
                previousPeerPort: 2459,
                newIp: '2.2.2.2',
                newPeerPort: 2459,
            }),
            '23514',
        );
        // Peer ports outside the network range are rejected on either side of the move.
        for (const [previousPeerPort, newPeerPort] of [
            [0, 2459],
            [2459, 65_536],
        ] as const) {
            await expectRejectsWithCode(
                h.db.insert(nodeEndpointChange).values({
                    nodePublicKey: 'ENDPOINT_CHANGE_NODE',
                    changedAt: later,
                    previousIp: '2.2.2.2',
                    previousPeerPort,
                    newIp: '3.3.3.3',
                    newPeerPort,
                }),
                '23514',
            );
        }
    });
});
