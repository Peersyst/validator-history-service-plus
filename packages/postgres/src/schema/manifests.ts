import { sql } from 'drizzle-orm';
import { pgTable, text, bigint, boolean, timestamp, primaryKey, index, check } from 'drizzle-orm/pg-core';
import { validator } from './validators.ts';

// Identity-rotation changelog. A revocation manifest carries no signing key, so signing_key
// is nullable: revocation is recorded as revoked = true with signing_key null (never dropped).
export const manifest = pgTable(
    'manifest',
    {
        masterKey: text('master_key')
            .notNull()
            .references(() => validator.masterKey),
        seq: bigint('seq', { mode: 'number' }).notNull(),
        observedAt: timestamp('observed_at', { withTimezone: true }).notNull(),
        signingKey: text('signing_key'),
        domain: text('domain'),
        revoked: boolean('revoked').notNull().default(false),
        manifestHex: text('manifest_hex'),
    },
    (t) => [
        primaryKey({ columns: [t.masterKey, t.seq] }),
        index('manifest_signing_key_idx')
            .on(t.signingKey)
            .where(sql`${t.signingKey} is not null`),
        check('manifest_revoked_shape', sql`${t.revoked} = false or ${t.signingKey} is null`),
    ],
);
