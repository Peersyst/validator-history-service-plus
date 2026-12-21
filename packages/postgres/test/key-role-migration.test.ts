import { expect, it } from '@jest/globals';
import { sql } from 'drizzle-orm';
import { applyTestMigrations, describeDb, expectRejectsWithCode, startTestDb } from './support/pg.ts';

const publisherId = `ED${'1'.repeat(64)}`;
const otherPublisherId = `ED${'2'.repeat(64)}`;

describeDb('ML-DSA key-role migration', () => {
    it('preserves legacy UNL history, foreign keys and uniqueness through upgrade and replay', async () => {
        const h = await startTestDb({ applyMigrations: false });
        try {
            await applyTestMigrations(h.db, 6);
            for (const statement of [
                sql`insert into publisher (publisher_id) values (${publisherId})`,
                sql`insert into publisher_manifest (publisher_id, seq, observed_at, manifest_hex)
                    values (${publisherId}, 1, now(), 'AB')`,
                sql`insert into validator (master_key, first_seen) values ('VALIDATOR', now())`,
                sql`insert into unl_list (publisher_id, list_sequence, version, source_uri, expiration_time,
                    accepted_at, blob, blob_sha256, signature, publisher_manifest_seq)
                    values (${publisherId}, 1, 1, 'https://publisher.example', now() + interval '1 day',
                        now(), 'blob', ${'A'.repeat(64)}, 'signature', 1)`,
                sql`insert into unl_list_entry (publisher_id, list_sequence, validator_master_key)
                    values (${publisherId}, 1, 'VALIDATOR')`,
            ]) {
                await h.db.execute(statement);
            }
            const before = await h.db.execute(sql`select * from unl_list_entry_current`);
            await applyTestMigrations(h.db);
            await applyTestMigrations(h.db);
            const after = await h.db.execute(sql`select * from unl_list_entry_current`);
            expect(after.rows).toEqual(before.rows);
            expect(after.rows).toHaveLength(1);
            await expectRejectsWithCode(
                h.db.execute(sql`
                insert into unl_list_entry (publisher_id, list_sequence, validator_master_key)
                    values (${publisherId}, 1, 'VALIDATOR')
            `),
                '23505',
            );
            await expectRejectsWithCode(
                h.db.execute(sql`
                insert into unl_list_entry (publisher_id, list_sequence, validator_master_key)
                    values (${publisherId}, 2, 'VALIDATOR')
            `),
                '23503',
            );
            await expectRejectsWithCode(
                h.db.execute(sql`
                insert into unl_list_entry (publisher_id, list_sequence, validator_master_key)
                    values (${otherPublisherId}, 1, 'VALIDATOR')
            `),
                '23503',
            );
            for (const invalid of ['A'.repeat(2623), 'G'.repeat(2624), 'ab'.repeat(1312)]) {
                await expectRejectsWithCode(
                    h.db.execute(sql`insert into publisher (publisher_id) values (${invalid})`),
                    '23514',
                );
            }
        } finally {
            await h.stop();
        }
    }, 120_000);
});
