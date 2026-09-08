import { expect, it } from '@jest/globals';
import { sql } from 'drizzle-orm';
import { applyTestMigrations, describeDb, expectRejectsWithCode, startTestDb } from './support/pg.ts';

describeDb('ML-DSA node topology migration', () => {
    it('preserves legacy intervals and uniqueness through migration and replay', async () => {
        const h = await startTestDb({ applyMigrations: false });
        try {
            await applyTestMigrations(h.db, 6);
            await h.db.execute(sql`
                insert into node (public_key, first_seen) values ('SOURCE', now()), ('LISTED', now());
                insert into node_peer_listing
                    (source_node_public_key, listed_node_public_key, epoch_start, last_seen_at, superseded_at)
                values
                    ('SOURCE', 'LISTED', '2026-05-01', '2026-05-02', '2026-05-03'),
                    ('SOURCE', 'LISTED', '2026-05-04', '2026-05-05', null)
            `);
            await applyTestMigrations(h.db);
            await applyTestMigrations(h.db);

            const rows = await h.db.execute(sql`
                select source_node_public_key, listed_node_public_key,
                    epoch_start::date::text, last_seen_at::date::text, superseded_at::date::text
                from node_peer_listing order by epoch_start
            `);
            expect(rows.rows).toEqual([
                {
                    source_node_public_key: 'SOURCE',
                    listed_node_public_key: 'LISTED',
                    epoch_start: '2026-05-01',
                    last_seen_at: '2026-05-02',
                    superseded_at: '2026-05-03',
                },
                {
                    source_node_public_key: 'SOURCE',
                    listed_node_public_key: 'LISTED',
                    epoch_start: '2026-05-04',
                    last_seen_at: '2026-05-05',
                    superseded_at: null,
                },
            ]);
            await expectRejectsWithCode(
                h.db.execute(sql`
                insert into node_peer_listing
                    (source_node_public_key, listed_node_public_key, epoch_start, last_seen_at, superseded_at)
                values ('SOURCE', 'LISTED', '2026-05-01', '2026-05-02', '2026-05-03')
            `),
                '23505',
            );
            await expectRejectsWithCode(
                h.db.execute(sql`
                insert into node_peer_listing
                    (source_node_public_key, listed_node_public_key, epoch_start, last_seen_at)
                values ('SOURCE', 'LISTED', '2026-05-06', '2026-05-06')
            `),
                '23505',
            );
        } finally {
            await h.stop();
        }
    }, 120_000);
});
