import { MANIFEST_REVOCATION_SEQUENCE } from '@vhs-plus/domain';
import { desc, isNotNull, sql } from 'drizzle-orm';
import {
    pgTable,
    pgView,
    text,
    bigint,
    boolean,
    timestamp,
    primaryKey,
    foreignKey,
    index,
    check,
} from 'drizzle-orm/pg-core';
import { node } from './nodes.ts';
import { validator } from './validators.ts';

const manifestRevocationSequenceSql = sql.raw(String(MANIFEST_REVOCATION_SEQUENCE));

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
        index('manifest_observed_brin').using('brin', t.observedAt),
        index('manifest_signing_key_idx').on(t.signingKey).where(isNotNull(t.signingKey)),
        check(
            'manifest_sequence_shape',
            sql`(${t.seq} = ${manifestRevocationSequenceSql} and ${t.revoked} = true and ${t.signingKey} is null)
                or (${t.seq} >= 0 and ${t.seq} < ${manifestRevocationSequenceSql} and ${t.revoked} = false)`,
        ),
        check(
            'manifest_verified_shape',
            sql`${t.manifestHex} is null or ${t.seq} = ${manifestRevocationSequenceSql} or ${t.signingKey} is not null`,
        ),
    ],
);

/**
 * The first observer-visible stream relay for a manifest identity key. This is connection evidence,
 * not validator identity and not necessarily the source of the durable candidate when conflicting
 * evidence exists for the same `(master_key, seq)`. RPC and publisher-list ingestion create no row.
 */
export const manifestFirstRelay = pgTable(
    'manifest_first_relay',
    {
        masterKey: text('master_key').notNull(),
        seq: bigint('seq', { mode: 'number' }).notNull(),
        reportingNodePublicKey: text('reporting_node_public_key')
            .notNull()
            .references(() => node.publicKey),
        firstObservedAt: timestamp('first_observed_at', { withTimezone: true }).notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.masterKey, t.seq] }),
        foreignKey({
            columns: [t.masterKey, t.seq],
            foreignColumns: [manifest.masterKey, manifest.seq],
        }),
        index('manifest_first_relay_observed_brin').using('brin', t.firstObservedAt),
    ],
);

/**
 * The newest manifest per validator master key, revocations included. A revoked identity surfaces
 * as revoked = true with signing_key and domain null, so consumers that only want a display domain
 * read coalesce(domain, ''). Grafana reads this view instead of re-deriving "latest manifest".
 */
export const manifestCurrent = pgView('manifest_current').as((qb) =>
    qb
        .selectDistinctOn([manifest.masterKey], {
            masterKey: manifest.masterKey,
            seq: manifest.seq,
            observedAt: manifest.observedAt,
            signingKey: manifest.signingKey,
            domain: manifest.domain,
            revoked: manifest.revoked,
        })
        .from(manifest)
        .orderBy(manifest.masterKey, desc(manifest.seq)),
);
