import { describe, expect, it } from '@jest/globals';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const packageDirectory = fileURLToPath(new URL('..', import.meta.url));
const migrationsDirectory = join(packageDirectory, 'migrations');

describe('Drizzle schema loader', () => {
    it('keeps one coherent fresh-only baseline plus its generated metadata', () => {
        expect(readdirSync(migrationsDirectory).filter((entry) => entry.endsWith('.sql'))).toEqual(['0000_init.sql']);
        expect(readdirSync(join(migrationsDirectory, 'meta')).sort()).toEqual(['0000_snapshot.json', '_journal.json']);

        const baseline = readFileSync(join(migrationsDirectory, '0000_init.sql'), 'utf8');
        expect(baseline).toContain('Fresh-only preproduction baseline');
        expect(baseline).toContain('forward migrations. Do not squash');
        expect(baseline).toContain('`drizzle-kit generate` is permitted');
        expect(baseline).toContain('PARTITION BY RANGE ("ledger_index")');
        expect(baseline).toContain('PARTITION BY RANGE ("observed_at")');
        expect(baseline).toContain('CREATE TABLE "ledger_branch"');
        expect(baseline).toContain('CREATE TABLE "node_peer_listing"');
        expect(baseline).toContain('CREATE TABLE "validation_retention_state"');
        expect(baseline).toContain('validation_rollup_hourly_classification_consistent');
        expect(baseline).toContain('CREATE VIEW "public"."node_peer_listing_current"');
        expect(baseline).not.toContain('"supported" boolean');

        const journal: unknown = JSON.parse(readFileSync(join(migrationsDirectory, 'meta/_journal.json'), 'utf8'));
        expect(journal).toMatchObject({
            version: '7',
            dialect: 'postgresql',
            entries: [{ idx: 0, version: '7', tag: '0000_init', breakpoints: true }],
        });
        const snapshot: unknown = JSON.parse(
            readFileSync(join(migrationsDirectory, 'meta/0000_snapshot.json'), 'utf8'),
        );
        expect(snapshot).toMatchObject({
            prevId: '00000000-0000-0000-0000-000000000000',
            version: '7',
            dialect: 'postgresql',
            tables: expect.objectContaining({
                'public.ledger_branch': expect.any(Object),
                'public.node_peer_listing': expect.any(Object),
                'public.validation_retention_state': expect.any(Object),
            }),
            views: expect.objectContaining({ 'public.node_peer_listing_current': expect.any(Object) }),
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
            expect(migrationSql).toContain(
                'CREATE INDEX "node_coverage_superseded_brin" ON "node_coverage" USING brin ("superseded_at")',
            );
            expect(migrationSql).toContain('"opportunity_count" integer NOT NULL');
            expect(migrationSql).toContain('"signed_in_window" integer NOT NULL');
            expect(migrationSql).toContain('validation_rollup_hourly_classification_consistent');
            expect(migrationSql).toContain('validation_rollup_daily_classification_consistent');
            expect(migrationSql).toContain('CREATE TABLE "validation_retention_state"');
            expect(migrationSql).toContain('"raw_floor_ledger_index" bigint DEFAULT 0 NOT NULL');
            expect(migrationSql).toContain('validation_retention_state_singleton');
            expect(migrationSql).not.toContain('"signed_full" integer NOT NULL');
        } finally {
            rmSync(outputDirectory, { recursive: true, force: true });
        }
    }, 30_000);
});
