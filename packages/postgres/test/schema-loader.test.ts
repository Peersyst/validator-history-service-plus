import { describe, expect, it } from '@jest/globals';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const packageDirectory = fileURLToPath(new URL('..', import.meta.url));
const migrationsDirectory = join(packageDirectory, 'migrations');

// The frozen fresh-install baseline has 34 tables plus 3 views. Every baseline table must appear as a
// CREATE TABLE and every view as a CREATE VIEW. New schema is added only by the forward migration.
const expectedTables = [
    'validation',
    'validator',
    'validator_status',
    'validation_rollup_hourly',
    'validation_rollup_daily',
    'node_probe_rollup_hourly',
    'node_probe_rollup_daily',
    'ledger_branch',
    'ledger_fork_validation',
    'amendment',
    'amendment_status',
    'amendment_vote',
    'amendment_vote_entry',
    'manifest',
    'node',
    'node_geo',
    'node_version',
    'node_state',
    'node_coverage',
    'node_prune_event',
    'node_peer_listing',
    'node_connection_session',
    'node_probe',
    'node_endpoint',
    'node_endpoint_change',
    'publisher',
    'publisher_manifest',
    'unl_list',
    'unl_list_entry',
    'negative_unl',
    'observer_status',
    'crawl_run',
    'collector_event',
    'validation_retention_state',
];

// The three preserved read-model views, pinned verbatim so the baseline cannot silently redefine or
// reproject them. The fact-model-hardening plan keeps these unchanged.
const ledgerViewDefinition = `CREATE VIEW "public"."ledger" AS (
    select
        ledger_index,
        case when count(*) = 1 then min(close_time) end as close_time,
        case when count(*) = 1 then min(ledger_hash) end as ledger_hash,
        case when count(*) = 1 then min(txn_count) end as txn_count,
        case when count(*) = 1 then min(first_corroborated_at) end as first_corroborated_at,
        count(*)::bigint as branch_count,
        count(*) > 1 as fork_detected
    from ledger_branch
    group by ledger_index
);`;

const ledgerForkViewDefinition = `CREATE VIEW "public"."ledger_fork" AS (
    select
        branch.ledger_index,
        branch.ledger_hash,
        branch.close_time,
        branch.txn_count,
        branch.first_corroborated_at,
        fork.branch_count
    from ledger_branch as branch
    join (
        select ledger_index, count(*)::bigint as branch_count
        from ledger_branch
        group by ledger_index
        having count(*) > 1
    ) as fork on fork.ledger_index = branch.ledger_index
);`;

const nodePeerListingCurrentViewDefinition =
    'CREATE VIEW "public"."node_peer_listing_current" AS (select "source_node_public_key", "listed_node_public_key", "epoch_start", "last_seen_at" from "node_peer_listing" where "node_peer_listing"."superseded_at" is null);';

function readJsonFile(path: string): unknown {
    try {
        return JSON.parse(readFileSync(path, 'utf8'));
    } catch (error) {
        throw new Error(`failed to read migration metadata from ${path}`, { cause: error });
    }
}

describe('Drizzle schema loader', () => {
    const baseline = readFileSync(join(migrationsDirectory, '0000_init.sql'), 'utf8');
    const journal = readJsonFile(join(migrationsDirectory, 'meta/_journal.json'));
    const baselineSnapshot = readJsonFile(join(migrationsDirectory, 'meta/0000_snapshot.json'));
    const latestSnapshot = readJsonFile(join(migrationsDirectory, 'meta/0007_snapshot.json'));
    const snapshotTables = (baselineSnapshot as { tables: Record<string, { columns: Record<string, unknown> }> })
        .tables;
    const latestSnapshotTables = (
        latestSnapshot as {
            tables: Record<
                string,
                {
                    columns: Record<string, unknown>;
                    indexes: Record<string, unknown>;
                    checkConstraints: Record<string, unknown>;
                }
            >;
        }
    ).tables;
    const boundedCompactionMigration = readFileSync(
        join(migrationsDirectory, '0001_bounded_validation_compaction.sql'),
        'utf8',
    );
    const monitoringEvidenceMigration = readFileSync(join(migrationsDirectory, '0002_monitoring_evidence.sql'), 'utf8');
    const currentStateViewsMigration = readFileSync(join(migrationsDirectory, '0003_current_state_views.sql'), 'utf8');
    const streamNetworkMismatchMigration = readFileSync(
        join(migrationsDirectory, '0004_stream_network_mismatch.sql'),
        'utf8',
    );
    const manifestFirstRelayMigration = readFileSync(
        join(migrationsDirectory, '0005_manifest_first_relay.sql'),
        'utf8',
    );
    const manifestObservedBrinMigration = readFileSync(
        join(migrationsDirectory, '0006_manifest_observed_brin.sql'),
        'utf8',
    );

    it('keeps the frozen baseline and ordered forward-migration layout', () => {
        expect(
            readdirSync(migrationsDirectory)
                .filter((entry) => entry.endsWith('.sql'))
                .sort(),
        ).toEqual([
            '0000_init.sql',
            '0001_bounded_validation_compaction.sql',
            '0002_monitoring_evidence.sql',
            '0003_current_state_views.sql',
            '0004_stream_network_mismatch.sql',
            '0005_manifest_first_relay.sql',
            '0006_manifest_observed_brin.sql',
            '0007_ml_dsa_key_roles.sql',
        ]);
        expect(readdirSync(join(migrationsDirectory, 'meta')).sort()).toEqual([
            '0000_snapshot.json',
            '0001_snapshot.json',
            '0002_snapshot.json',
            '0003_snapshot.json',
            '0004_snapshot.json',
            '0005_snapshot.json',
            '0006_snapshot.json',
            '0007_snapshot.json',
            '_journal.json',
        ]);

        // The baseline retains its fresh-only header and both physical partition clauses that Drizzle
        // cannot express. Bounded compaction changes only the forward migration.
        expect(baseline).toContain('Fresh-only preproduction baseline generated by Drizzle');
        expect(baseline).toContain('cannot express PostgreSQL `PARTITION BY`');
        expect(baseline).toContain('PARTITION BY RANGE ("ledger_index")');
        expect(baseline).toContain('PARTITION BY RANGE ("observed_at")');
        expect(baseline).not.toContain('classified_floor_ledger_index');
        expect(baseline).not.toContain('validation_partition_rollup_hourly');
    });

    it('keeps schema creation, data backfill, and floor-order enforcement in one safe migration', () => {
        expect(boundedCompactionMigration).toContain('CREATE TABLE "validation_partition_rollup_hourly"');
        expect(boundedCompactionMigration).toContain(
            'ALTER TABLE "validation_retention_state" ADD COLUMN "classified_floor_ledger_index" bigint DEFAULT 0 NOT NULL',
        );
        expect(boundedCompactionMigration).toContain('validation_retention_state_classified_floor_nonneg');
        expect(boundedCompactionMigration).toContain('validation_retention_state_classified_floor_safe');
        expect(boundedCompactionMigration).toContain('validation_retention_state_next_rollup_hour_utc');
        expect(boundedCompactionMigration).toContain('validation_retention_state_initial_rollup_hour_utc');
        expect(boundedCompactionMigration).toContain('SET "classified_floor_ledger_index" = "raw_floor_ledger_index";');
        expect(boundedCompactionMigration).toContain('ADD CONSTRAINT "validation_retention_state_floor_order" CHECK');
        expect(boundedCompactionMigration).toContain(
            '"raw_floor_ledger_index" <= "validation_retention_state"."classified_floor_ledger_index"',
        );
        expect(boundedCompactionMigration).not.toContain('DROP CONSTRAINT');
        expect(boundedCompactionMigration.indexOf('SET "classified_floor_ledger_index"')).toBeLessThan(
            boundedCompactionMigration.indexOf('ADD CONSTRAINT "validation_retention_state_floor_order"'),
        );
    });

    it('keeps the monitoring evidence migration additive and complete', () => {
        expect(monitoringEvidenceMigration).toContain('CREATE TABLE "equivocation_evidence"');
        expect(monitoringEvidenceMigration).toContain('ADD COLUMN "majority_at" timestamp with time zone');
        expect(monitoringEvidenceMigration).toContain('equivocation_evidence_pk');
        expect(monitoringEvidenceMigration).toContain('equivocation_evidence_ledger_index_safe_positive');
        expect(monitoringEvidenceMigration).toContain('equivocation_evidence_lower_hash_upper_hex');
        expect(monitoringEvidenceMigration).toContain('equivocation_evidence_upper_hash_upper_hex');
        expect(monitoringEvidenceMigration).toContain('equivocation_evidence_hash_order');
        expect(monitoringEvidenceMigration).toContain('equivocation_evidence_ledger_brin');
        expect(monitoringEvidenceMigration).not.toContain('DROP ');
    });

    // The seven current-state views are the read contract Grafana dashboards and alert rules
    // depend on. They must all exist, the migration must stay view-only, and nothing may drop
    // or redefine earlier schema.
    const grafanaViewNames = [
        'amendment_status_current',
        'amendment_vote_current',
        'manifest_current',
        'unl_list_current',
        'unl_list_entry_current',
        'unl_validator_current',
        'observer_status_current',
    ];

    it('keeps the current-state views migration view-only and complete', () => {
        for (const view of grafanaViewNames) {
            expect(currentStateViewsMigration).toContain(`CREATE VIEW "public"."${view}" AS (`);
        }
        expect(currentStateViewsMigration.match(/CREATE VIEW /g) ?? []).toHaveLength(grafanaViewNames.length);
        expect(currentStateViewsMigration).not.toContain('DROP ');
        expect(currentStateViewsMigration).not.toContain('CREATE TABLE');
        expect(currentStateViewsMigration).not.toContain('ALTER TABLE');
        // Self-contained definitions only: a view must never read another view, so migration
        // statement order can never break creation.
        for (const view of grafanaViewNames) {
            const others = grafanaViewNames.filter((name) => name !== view);
            const definition = currentStateViewsMigration.split(`"${view}" AS (`)[1]?.split(');')[0] ?? '';
            for (const other of others) {
                expect(definition).not.toContain(other);
            }
        }
    });

    it('adds bounded stream mismatch episodes and dashboard status in one forward migration', () => {
        expect(streamNetworkMismatchMigration).toContain('CREATE TABLE "stream_network_mismatch"');
        expect(streamNetworkMismatchMigration).toContain('stream_network_mismatch_episode_identity');
        expect(streamNetworkMismatchMigration).toContain('stream_network_mismatch_recent_until_brin');
        expect(streamNetworkMismatchMigration).toContain('stream_network_mismatch_observation_order');
        expect(streamNetworkMismatchMigration).toContain(
            '"expected_network_id" >= 0 and "stream_network_mismatch"."expected_network_id" <= 4294967295 and "stream_network_mismatch"."actual_network_id" >= 0 and "stream_network_mismatch"."actual_network_id" <= 4294967295',
        );
        expect(streamNetworkMismatchMigration).toContain('stream_network_mismatch_different_networks');
        expect(streamNetworkMismatchMigration).toContain('CREATE VIEW "public"."stream_network_mismatch_status"');
        expect(streamNetworkMismatchMigration).toContain("'network_mismatch'");
    });

    it('creates the complete physical catalog and preserved views', () => {
        // Every physical table exists exactly once as a CREATE TABLE, and no view is emitted as a table.
        for (const table of expectedTables) {
            expect(baseline).toContain(`CREATE TABLE "${table}" (`);
        }
        expect(baseline).not.toContain('CREATE TABLE "ledger" (');
        expect(baseline).not.toContain('CREATE TABLE "ledger_fork" (');
        expect(baseline).not.toContain('CREATE TABLE "node_peer_listing_current" (');

        // Exactly the three preserved views, with their definitions unchanged.
        expect(baseline).toContain(ledgerViewDefinition);
        expect(baseline).toContain(ledgerForkViewDefinition);
        expect(baseline).toContain(nodePeerListingCurrentViewDefinition);
        expect(baseline.match(/CREATE VIEW /g) ?? []).toHaveLength(3);
    });

    it('keeps validator and amendment vote schema backstops', () => {
        // Packet 06: validator_status keyed by (master_key, flag_ledger_index). Redundant unique index gone.
        expect(baseline).toContain(
            'CONSTRAINT "validator_status_master_key_flag_ledger_index_pk" PRIMARY KEY("master_key","flag_ledger_index")',
        );
        expect(baseline).not.toContain('validator_status_one_per_flag');

        // Packet 06: amendment vote sets are a header keyed by flag ledger plus a yes-entry table with a
        // composite foreign key back to the header. No per-amendment boolean vote survives.
        expect(baseline).toContain(
            'CONSTRAINT "amendment_vote_validator_master_key_flag_ledger_index_pk" PRIMARY KEY("validator_master_key","flag_ledger_index")',
        );
        expect(baseline).toContain('CREATE TABLE "amendment_vote_entry" (');
        expect(baseline).toContain('REFERENCES "public"."amendment_vote"("validator_master_key","flag_ledger_index")');
        expect(baseline).not.toContain('amendment_vote_one_per_flag');
        expect(baseline).not.toContain('"vote" boolean');
    });

    it('keeps node, rollup, and NegativeUNL schema backstops', () => {
        // Packet 05: node_coverage is one current row (last_observed_at, no epoch/superseded history).
        // Rare prune and endpoint moves are their own forever-history tables.
        expect(baseline).toContain('"last_observed_at" timestamp with time zone NOT NULL');
        expect(baseline).not.toContain('node_coverage_superseded_brin');
        expect(baseline).not.toContain('node_coverage_one_current');
        expect(baseline).not.toContain('node_coverage_span_shape');
        expect(baseline).toContain('node_coverage_oldest_ledger_safe_positive');
        expect(baseline).toContain('node_coverage_newest_ledger_safe_positive');
        expect(baseline).toContain('node_prune_event_count_decrease');
        expect(baseline).toContain('"peer_port" integer NOT NULL');
        expect(baseline).toContain('node_endpoint_peer_port_range');
        expect(baseline).toContain('node_endpoint_change_actual_change');

        // Packet 03: both validation rollups carry full_in_window_observed.
        expect(baseline).toContain('"full_in_window_observed" integer NOT NULL');
        expect(baseline).toContain('validation_rollup_hourly_classification_consistent');
        expect(baseline).toContain('validation_rollup_daily_classification_consistent');
        expect(baseline).not.toContain('"parent_hash" text');
        expect(baseline).not.toContain('ledger_branch_parent_hash_upper_hex');

        // Packet 08: negative_unl drops disabled_from_time but keeps disabled_to_time and lifecycle.
        expect(baseline).not.toContain('disabled_from_time');
        expect(baseline).toContain('"disabled_to_time" timestamp with time zone');
        expect(baseline).toContain('negative_unl_close_time_lifecycle');
    });

    it('adds bounded first-relay evidence without changing canonical manifest history', () => {
        expect(manifestFirstRelayMigration).toContain('CREATE TABLE "manifest_first_relay"');
        expect(manifestFirstRelayMigration).toContain('PRIMARY KEY("master_key","seq")');
        expect(manifestFirstRelayMigration).toContain(
            'FOREIGN KEY ("reporting_node_public_key") REFERENCES "public"."node"("public_key")',
        );
        expect(manifestFirstRelayMigration).toContain(
            'FOREIGN KEY ("master_key","seq") REFERENCES "public"."manifest"("master_key","seq")',
        );
        expect(manifestFirstRelayMigration).toContain(
            'CREATE INDEX "manifest_first_relay_observed_brin" ON "manifest_first_relay" USING brin',
        );
        expect(manifestFirstRelayMigration).not.toContain('ALTER TABLE "manifest" ADD COLUMN');
    });

    it('adds the manifest observation-time BRIN without changing table shape', () => {
        expect(manifestObservedBrinMigration).toBe(
            'CREATE INDEX "manifest_observed_brin" ON "manifest" USING brin ("observed_at");',
        );
        expect(manifestObservedBrinMigration).not.toContain('ALTER TABLE');
    });

    it('keeps general catalog backstops and close-reason vocabulary', () => {
        // Preserved catalog backstops from earlier packets.
        expect(baseline).toContain('CREATE TABLE "validation_retention_state"');
        expect(baseline).toContain('INSERT INTO "validation_retention_state" DEFAULT VALUES;');
        expect(baseline).toContain('validation_retention_state_floor_safe');
        expect(baseline).toContain('node_probe_result_check');
        expect(baseline).toContain('node_probe_outcome_shape');
        expect(baseline).toContain('manifest_verified_shape');
        expect(baseline).toContain('manifest_sequence_shape');
        expect(baseline).toContain('"txn_count" bigint NOT NULL');
        expect(baseline).toContain('"first_corroborated_at" timestamp with time zone NOT NULL');
        expect(baseline).toContain('"enabled" boolean NOT NULL');
        expect(baseline).not.toContain('"supported" boolean');

        // The stale close reason is part of the baseline close-reason vocabulary.
        expect(baseline).toContain(
            "in ('close', 'error', 'observer_shutdown', 'observer_restart', 'superseded', 'stale')",
        );
    });

    it('keeps the baseline journal and snapshot metadata', () => {
        expect(journal).toMatchObject({
            version: '7',
            dialect: 'postgresql',
            entries: [
                { idx: 0, version: '7', tag: '0000_init', breakpoints: true },
                {
                    idx: 1,
                    version: '7',
                    tag: '0001_bounded_validation_compaction',
                    breakpoints: true,
                },
                { idx: 2, version: '7', tag: '0002_monitoring_evidence', breakpoints: true },
                { idx: 3, version: '7', tag: '0003_current_state_views', breakpoints: true },
                { idx: 4, version: '7', tag: '0004_stream_network_mismatch', breakpoints: true },
                { idx: 5, version: '7', tag: '0005_manifest_first_relay', breakpoints: true },
                { idx: 6, version: '7', tag: '0006_manifest_observed_brin', breakpoints: true },
                { idx: 7, version: '7', tag: '0007_ml_dsa_key_roles', breakpoints: true },
            ],
        });
        expect(baselineSnapshot).toMatchObject({
            prevId: '00000000-0000-0000-0000-000000000000',
            version: '7',
            dialect: 'postgresql',
            tables: expect.objectContaining({
                'public.ledger_branch': expect.any(Object),
                'public.ledger_fork_validation': expect.any(Object),
                'public.amendment_vote_entry': expect.any(Object),
                'public.node_prune_event': expect.any(Object),
                'public.node_endpoint_change': expect.any(Object),
                'public.node_peer_listing': expect.any(Object),
                'public.validation_retention_state': expect.any(Object),
            }),
            views: expect.objectContaining({
                'public.ledger': expect.any(Object),
                'public.ledger_fork': expect.any(Object),
                'public.node_peer_listing_current': expect.any(Object),
            }),
        });
    });

    it('keeps the regenerated snapshot catalog shape', () => {
        expect(baselineSnapshot).toMatchObject({
            tables: expect.objectContaining({
                'public.node_probe': expect.objectContaining({
                    checkConstraints: expect.objectContaining({
                        node_probe_result_check: expect.any(Object),
                        node_probe_outcome_shape: expect.any(Object),
                    }),
                }),
                'public.amendment_status': expect.objectContaining({
                    columns: expect.objectContaining({
                        enabled: expect.objectContaining({ notNull: true }),
                    }),
                }),
                'public.node_coverage': expect.objectContaining({
                    columns: expect.objectContaining({
                        last_observed_at: expect.objectContaining({ notNull: true }),
                    }),
                }),
                'public.node_endpoint': expect.objectContaining({
                    columns: expect.objectContaining({
                        peer_port: expect.objectContaining({ notNull: true }),
                    }),
                }),
            }),
        });

        // The removed column must be absent from the regenerated snapshot's negative_unl definition.
        const negativeUnlColumns = Object.keys(snapshotTables['public.negative_unl']?.columns ?? {});
        expect(negativeUnlColumns).not.toContain('disabled_from_time');
        expect(negativeUnlColumns).toContain('disabled_to_time');
        expect(Object.keys(snapshotTables['public.node_endpoint']?.columns ?? {})).not.toContain('port');
        expect(Object.keys(snapshotTables)).toHaveLength(expectedTables.length);

        // The baseline snapshot carries the widened close-reason vocabulary so drizzle-kit generates
        // forward from a state that already includes 'stale'.
        expect(JSON.stringify(snapshotTables['public.node_connection_session'] ?? {})).toContain(
            "'superseded', 'stale'",
        );
    });

    it('pins the latest snapshot to the bounded compaction and monitoring evidence schema', () => {
        expect(latestSnapshot).toMatchObject({
            version: '7',
            dialect: 'postgresql',
            tables: expect.objectContaining({
                'public.validation_partition_rollup_hourly': expect.any(Object),
                'public.validation_retention_state': expect.any(Object),
                'public.stream_network_mismatch': expect.any(Object),
            }),
            views: expect.objectContaining({
                ...Object.fromEntries(grafanaViewNames.map((view) => [`public.${view}`, expect.any(Object)])),
                'public.stream_network_mismatch_status': expect.any(Object),
            }),
        });
        expect(Object.keys(latestSnapshotTables)).toHaveLength(expectedTables.length + 4);
        expect(latestSnapshotTables['public.node_peer_listing']).toMatchObject({
            columns: expect.objectContaining({ id: expect.objectContaining({ primaryKey: true, notNull: true }) }),
            indexes: expect.objectContaining({
                node_peer_listing_epoch: expect.objectContaining({ isUnique: true }),
                node_peer_listing_one_current: expect.objectContaining({ isUnique: true }),
            }),
        });
        expect(latestSnapshotTables['public.manifest']).toMatchObject({
            indexes: expect.objectContaining({
                manifest_observed_brin: expect.objectContaining({ method: 'brin' }),
            }),
        });
        expect(latestSnapshotTables['public.manifest_first_relay']).toMatchObject({
            columns: expect.objectContaining({
                master_key: expect.objectContaining({ notNull: true }),
                seq: expect.objectContaining({ notNull: true }),
                reporting_node_public_key: expect.objectContaining({ notNull: true }),
                first_observed_at: expect.objectContaining({ notNull: true }),
            }),
        });
        expect(latestSnapshotTables['public.stream_network_mismatch']?.checkConstraints).toMatchObject({
            stream_network_mismatch_network_ids_safe_nonneg: {
                name: 'stream_network_mismatch_network_ids_safe_nonneg',
                value: '"stream_network_mismatch"."expected_network_id" >= 0 and "stream_network_mismatch"."expected_network_id" <= 4294967295 and "stream_network_mismatch"."actual_network_id" >= 0 and "stream_network_mismatch"."actual_network_id" <= 4294967295',
            },
        });
        expect(latestSnapshotTables['public.amendment_status']).toMatchObject({
            columns: expect.objectContaining({
                majority_at: expect.objectContaining({ notNull: false }),
            }),
        });
        expect(latestSnapshotTables['public.equivocation_evidence']).toMatchObject({
            columns: expect.objectContaining({
                validator_master_key: expect.objectContaining({ notNull: true }),
                ledger_index: expect.objectContaining({ notNull: true }),
                lower_hash: expect.objectContaining({ notNull: true }),
                upper_hash: expect.objectContaining({ notNull: true }),
                lower_signing_time: expect.objectContaining({ notNull: false }),
                lower_arrival_time: expect.objectContaining({ notNull: true }),
                upper_signing_time: expect.objectContaining({ notNull: false }),
                upper_arrival_time: expect.objectContaining({ notNull: true }),
            }),
            checkConstraints: expect.objectContaining({
                equivocation_evidence_ledger_index_safe_positive: expect.any(Object),
                equivocation_evidence_lower_hash_upper_hex: expect.any(Object),
                equivocation_evidence_upper_hash_upper_hex: expect.any(Object),
                equivocation_evidence_hash_order: expect.any(Object),
            }),
        });
        expect(latestSnapshotTables['public.validation_retention_state']).toMatchObject({
            columns: expect.objectContaining({
                raw_floor_ledger_index: expect.any(Object),
                classified_floor_ledger_index: expect.objectContaining({
                    default: 0,
                    notNull: true,
                }),
                next_rollup_hour_start: expect.any(Object),
                initial_rollup_hour_start: expect.any(Object),
            }),
            checkConstraints: expect.objectContaining({
                validation_retention_state_floor_order: expect.any(Object),
                validation_retention_state_next_rollup_hour_utc: expect.any(Object),
                validation_retention_state_initial_rollup_hour_utc: expect.any(Object),
            }),
        });
        expect(latestSnapshotTables['public.validation_partition_rollup_hourly']).toMatchObject({
            columns: expect.objectContaining({
                partition_start: expect.objectContaining({ notNull: true }),
                validator_master_key: expect.objectContaining({ notNull: true }),
                hour_start: expect.objectContaining({ notNull: true }),
                opportunity_count: expect.objectContaining({ notNull: true }),
                arr_gte_30s: expect.objectContaining({ notNull: true }),
            }),
            checkConstraints: expect.objectContaining({
                validation_partition_rollup_hourly_partition_start_safe_nonneg: expect.any(Object),
                validation_partition_rollup_hourly_counts_nonneg: expect.any(Object),
                validation_partition_rollup_hourly_classification_consistent: expect.any(Object),
            }),
        });
    });

    it('generates a migration from the TypeScript schema in a temporary directory', () => {
        const outputDirectory = mkdtempSync(join(tmpdir(), 'vhs-plus-schema-check-'));

        try {
            const result = spawnSync(
                'pnpm',
                [
                    'exec',
                    'drizzle-kit',
                    'generate',
                    '--dialect=postgresql',
                    '--schema=./src/schema/index.ts',
                    `--out=${outputDirectory}`,
                    '--name=schema_check',
                ],
                { cwd: packageDirectory, encoding: 'utf8' },
            );

            expect({ status: result.status, stdout: result.stdout, stderr: result.stderr }).toEqual(
                expect.objectContaining({ status: 0 }),
            );
            expect(`${result.stdout}\n${result.stderr}`).not.toContain('ERR_PACKAGE_PATH_NOT_EXPORTED');
            const migrationFile = readdirSync(outputDirectory).find((entry) => entry.endsWith('_schema_check.sql'));
            expect(migrationFile).toBeDefined();
            if (migrationFile === undefined) {
                throw new Error('drizzle-kit did not generate the schema-check migration');
            }
            const migrationSql = readFileSync(join(outputDirectory, migrationFile), 'utf8');
            expect(migrationSql).toContain('"opportunity_count" integer NOT NULL');
            expect(migrationSql).toContain('"signed_in_window" integer NOT NULL');
            expect(migrationSql).toContain('"full_in_window_observed" integer NOT NULL');
            expect(migrationSql).toContain('validation_rollup_hourly_classification_consistent');
            expect(migrationSql).toContain('validation_rollup_daily_classification_consistent');
            expect(migrationSql).toContain('CREATE TABLE "validation_partition_rollup_hourly"');
            expect(migrationSql).toContain('validation_partition_rollup_hourly_counts_nonneg');
            expect(migrationSql).toContain('validation_partition_rollup_hourly_classification_consistent');
            expect(migrationSql).toContain('CREATE TABLE "validation_retention_state"');
            expect(migrationSql).toContain('CREATE TABLE "ledger_branch"');
            expect(migrationSql).toContain('CREATE TABLE "ledger_fork_validation"');
            expect(migrationSql).toContain('CREATE TABLE "equivocation_evidence"');
            expect(migrationSql).toContain('"majority_at" timestamp with time zone');
            expect(migrationSql).toContain('CREATE TABLE "amendment_vote_entry"');
            expect(migrationSql).toContain('CREATE TABLE "node_prune_event"');
            expect(migrationSql).toContain('CREATE TABLE "node_endpoint_change"');
            expect(migrationSql).toContain('CREATE TABLE "stream_network_mismatch"');
            expect(migrationSql).toContain('CREATE INDEX "manifest_observed_brin"');
            expect(migrationSql).toContain('CREATE VIEW "public"."stream_network_mismatch_status"');
            expect(migrationSql).toContain('"peer_port" integer NOT NULL');
            expect(migrationSql).toContain('node_endpoint_peer_port_range');
            expect(migrationSql).toContain('CREATE VIEW "public"."ledger"');
            expect(migrationSql).toContain('CREATE VIEW "public"."ledger_fork"');
            for (const view of grafanaViewNames) {
                expect(migrationSql).toContain(`CREATE VIEW "public"."${view}"`);
            }
            expect(migrationSql).not.toContain('CREATE TABLE "ledger" (');
            expect(migrationSql).toContain('"last_observed_at" timestamp with time zone NOT NULL');
            expect(migrationSql).not.toContain('"parent_hash" text');
            expect(migrationSql).toContain('"raw_floor_ledger_index" bigint DEFAULT 0 NOT NULL');
            expect(migrationSql).toContain('"classified_floor_ledger_index" bigint DEFAULT 0 NOT NULL');
            expect(migrationSql).toContain('"next_rollup_hour_start" timestamp with time zone');
            expect(migrationSql).toContain('"initial_rollup_hour_start" timestamp with time zone');
            expect(migrationSql).toContain('validation_retention_state_singleton');
            expect(migrationSql).toContain('validation_retention_state_floor_order');
            expect(migrationSql).toContain('validation_retention_state_next_rollup_hour_utc');
            expect(migrationSql).toContain('validation_retention_state_initial_rollup_hour_utc');
            expect(migrationSql).not.toContain('"signed_full" integer NOT NULL');
            expect(migrationSql).not.toContain('node_coverage_superseded_brin');
            expect(migrationSql).not.toContain('disabled_from_time');
        } finally {
            rmSync(outputDirectory, { recursive: true, force: true });
        }
    }, 30_000);
});
