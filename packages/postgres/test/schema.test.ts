import { it, expect, beforeAll, afterAll, afterEach } from '@jest/globals';
import { eq, sql } from 'drizzle-orm';
import {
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
    validationRollupHourly,
    negativeUnl,
    crawlRun,
    manifest,
    publisher,
    publisherManifest,
    unlList,
    amendment,
    amendmentVote,
    node,
    nodeCoverage,
    nodeProbe,
    ledger,
    ledgerBranch,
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
                to_regclass('public.node_peer_listing') is not null as node_peer_listing,
                to_regclass('public.node_peer_listing_current') is not null as node_peer_listing_current,
                to_regclass('public.validation_retention_state') is not null as validation_retention_state,
                to_regclass('public.validation_rollup_hourly') is not null as validation_rollup_hourly,
                to_regclass('public.validation_rollup_daily') is not null as validation_rollup_daily,
                pg_get_partkeydef('public.validation'::regclass) = 'RANGE (ledger_index)' as validation_partitioned,
                pg_get_partkeydef('public.node_probe'::regclass) = 'RANGE (observed_at)' as node_probe_partitioned,
                not exists (
                    select 1 from information_schema.columns
                    where table_schema = 'public' and table_name = 'amendment_status' and column_name = 'supported'
                ) as amendment_supported_absent
        `);

        expect(result.rows).toEqual([
            {
                ledger_branch: true,
                node_peer_listing: true,
                node_peer_listing_current: true,
                validation_retention_state: true,
                validation_rollup_hourly: true,
                validation_rollup_daily: true,
                validation_partitioned: true,
                node_probe_partitioned: true,
                amendment_supported_absent: true,
            },
        ]);
    });

    it('enforces canonical ledger values at their valid boundaries', async () => {
        const closeTime = new Date('2026-04-01T00:00:00.000Z');
        const canonicalHash = 'A'.repeat(64);
        await h.db.insert(ledger).values([
            { ledgerIndex: 1, closeTime, ledgerHash: canonicalHash, txnCount: 0 },
            { ledgerIndex: Number.MAX_SAFE_INTEGER, closeTime, ledgerHash: canonicalHash, txnCount: 1 },
        ]);
        await h.db.insert(ledgerBranch).values({
            ledgerIndex: 1,
            closeTime,
            ledgerHash: 'B'.repeat(64),
            txnCount: 0,
        });

        for (const ledgerIndex of [0, -1, Number.MAX_SAFE_INTEGER + 1]) {
            await expectRejectsWithCode(
                h.db.insert(ledger).values({ ledgerIndex, closeTime, ledgerHash: canonicalHash, txnCount: 0 }),
                '23514',
            );
        }
        for (const ledgerHash of ['a'.repeat(64), 'A'.repeat(63), `${'A'.repeat(63)}G`]) {
            await expectRejectsWithCode(
                h.db.insert(ledger).values({ ledgerIndex: 2, closeTime, ledgerHash, txnCount: 0 }),
                '23514',
            );
        }
        await expectRejectsWithCode(
            h.db.insert(ledger).values({ ledgerIndex: 2, closeTime, ledgerHash: canonicalHash, txnCount: -1 }),
            '23514',
        );
        await expectRejectsWithCode(
            h.db.insert(ledgerBranch).values({
                ledgerIndex: 1,
                closeTime,
                ledgerHash: 'invalid',
                txnCount: 0,
            }),
            '23514',
        );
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
                amendmentId,
                changedAt: observedAt,
                vote: true,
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
        // partition setup is needed. Every count is notNull, so all 14 are supplied and only one is
        // driven negative to trip the backstop.
        await h.db.insert(validator).values({ masterKey: 'V9', firstSeen: new Date() }).onConflictDoNothing();
        await expectRejectsWithCode(
            h.db.insert(validationRollupHourly).values({
                validatorMasterKey: 'V9',
                hourStart: new Date('2026-04-01T00:00:00.000Z'),
                opportunityCount: -1,
                signedInWindow: 0,
                lateFullOnly: 0,
                partialOnly: 0,
                canonicalFullObserved: 0,
                canonicalPartialOnlyObserved: 0,
                divergent: 0,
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
        await h.db.insert(crawlRun).values([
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
        const closeReasons = ['close', 'error', 'observer_shutdown', 'observer_restart', 'superseded'] as const;
        await h.db.insert(node).values(
            closeReasons.map((reason) => ({ publicKey: `CONNECTION_${reason}`, firstSeen: openedAt })),
        );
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
                closeReason: 'done',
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
            '23505', // unique_violation (validator_status_one_per_flag)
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

    it('rejects a second amendment_vote for the same (validator_master_key, amendment_id, flag_ledger_index)', async () => {
        const amendmentId = 'A'.repeat(64);
        await h.db.insert(validator).values({ masterKey: 'V8', firstSeen: new Date() }).onConflictDoNothing();
        await h.db.insert(amendment).values({ amendmentId }).onConflictDoNothing();
        await h.db.insert(amendmentVote).values({
            validatorMasterKey: 'V8',
            amendmentId,
            changedAt: new Date('2026-04-01T00:00:00.000Z'),
            vote: true,
            flagLedgerIndex: 100,
        });
        await expectRejectsWithCode(
            h.db.insert(amendmentVote).values({
                validatorMasterKey: 'V8',
                amendmentId,
                changedAt: new Date('2026-04-01T00:01:00.000Z'),
                vote: false,
                flagLedgerIndex: 100,
            }),
            '23505', // unique_violation (amendment_vote_one_per_flag)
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
                disabledFromTime: disabledAt,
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
                result: 'unknown',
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

    it('allows the validation retention sentinel but rejects unsafe raw floor indexes', async () => {
        await h.db.insert(validationRetentionState).values({ rawFloorLedgerIndex: 0 });
        await h.db.delete(validationRetentionState);
        await h.db.insert(validationRetentionState).values({ rawFloorLedgerIndex: Number.MAX_SAFE_INTEGER });
        await h.db.delete(validationRetentionState);

        for (const rawFloorLedgerIndex of [-1, Number.MAX_SAFE_INTEGER + 1]) {
            await expectRejectsWithCode(
                h.db.insert(validationRetentionState).values({ rawFloorLedgerIndex }),
                '23514',
            );
        }
    });

    it('rejects a node_coverage row superseded before its epoch start (node_coverage_superseded_order)', async () => {
        await h.db.insert(node).values({ publicKey: 'N1', firstSeen: new Date() }).onConflictDoNothing();
        await expectRejectsWithCode(
            h.db.insert(nodeCoverage).values({
                nodePublicKey: 'N1',
                epochStart: new Date('2026-04-01T00:10:00.000Z'),
                lastSeenAt: new Date('2026-04-01T00:10:00.000Z'),
                supersededAt: new Date('2026-04-01T00:00:00.000Z'),
            }),
            '23514', // check_violation (node_coverage_superseded_order)
        );
    });

    it('rejects a node_coverage row with oldest_ledger set but ledger_ranges null (node_coverage_span_shape)', async () => {
        await h.db.insert(node).values({ publicKey: 'N2', firstSeen: new Date() }).onConflictDoNothing();
        await expectRejectsWithCode(
            h.db.insert(nodeCoverage).values({
                nodePublicKey: 'N2',
                epochStart: new Date('2026-04-01T00:00:00.000Z'),
                oldestLedger: 100,
                ledgerRanges: null,
                lastSeenAt: new Date('2026-04-01T00:00:00.000Z'),
            }),
            '23514', // check_violation (node_coverage_span_shape)
        );
    });

    it('accepts a node_coverage row with a full span and a later supersede', async () => {
        await h.db.insert(node).values({ publicKey: 'N3', firstSeen: new Date() }).onConflictDoNothing();
        await h.db.insert(nodeCoverage).values({
            nodePublicKey: 'N3',
            epochStart: new Date('2026-04-01T00:00:00.000Z'),
            oldestLedger: 100,
            ledgerRanges: 3,
            newestLedger: 500,
            ledgerCount: 400,
            lastSeenAt: new Date('2026-04-01T00:05:00.000Z'),
            supersededAt: new Date('2026-04-01T00:10:00.000Z'),
        });
        const rows = await h.db.select().from(nodeCoverage).where(eq(nodeCoverage.nodePublicKey, 'N3'));
        expect(rows).toHaveLength(1);
    });

    it('accepts a node_coverage row with a fully-null span (unknown coverage)', async () => {
        await h.db.insert(node).values({ publicKey: 'N4', firstSeen: new Date() }).onConflictDoNothing();
        await h.db.insert(nodeCoverage).values({
            nodePublicKey: 'N4',
            epochStart: new Date('2026-04-01T00:00:00.000Z'),
            lastSeenAt: new Date('2026-04-01T00:00:00.000Z'),
        });
        const rows = await h.db.select().from(nodeCoverage).where(eq(nodeCoverage.nodePublicKey, 'N4'));
        expect(rows).toHaveLength(1);
    });

    it('constrains node coverage ledger indexes to positive safe integers', async () => {
        const observedAt = new Date('2026-04-01T00:00:00.000Z');
        await h.db.insert(node).values([
            { publicKey: 'COVERAGE_VALID', firstSeen: observedAt },
            ...['OLDEST_ZERO', 'OLDEST_NEGATIVE', 'OLDEST_UNSAFE', 'NEWEST_ZERO', 'NEWEST_NEGATIVE', 'NEWEST_UNSAFE'].map(
                (suffix) => ({ publicKey: `COVERAGE_${suffix}`, firstSeen: observedAt }),
            ),
        ]);
        await h.db.insert(nodeCoverage).values({
            nodePublicKey: 'COVERAGE_VALID',
            epochStart: observedAt,
            oldestLedger: 1,
            ledgerRanges: 1,
            newestLedger: Number.MAX_SAFE_INTEGER,
            lastSeenAt: observedAt,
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
                    epochStart: observedAt,
                    oldestLedger: column === 'oldestLedger' ? value : null,
                    ledgerRanges: column === 'oldestLedger' ? 1 : null,
                    newestLedger: column === 'newestLedger' ? value : null,
                    lastSeenAt: observedAt,
                }),
                '23514',
            );
        }
    });
});
