import {
    pgTable,
    pgView,
    text,
    bigint,
    bigserial,
    integer,
    boolean,
    timestamp,
    primaryKey,
    foreignKey,
    uniqueIndex,
    index,
    check,
} from 'drizzle-orm/pg-core';
import { and, desc, eq, isNull, sql } from 'drizzle-orm';
import { manifest } from './manifests.ts';
import { validator } from './validators.ts';

const maxSafeIntegerSql = sql.raw(String(Number.MAX_SAFE_INTEGER));

export const publisher = pgTable(
    'publisher',
    {
        publisherId: text('publisher_id').primaryKey(),
        uri: text('uri'),
        name: text('name'),
    },
    (t) => [
        check(
            'publisher_id_upper_hex',
            sql`length(${t.publisherId}) in (66, 2624) and ${t.publisherId} ~ '^[0-9A-F]+$'`,
        ),
    ],
);

export const publisherManifest = pgTable(
    'publisher_manifest',
    {
        publisherId: text('publisher_id')
            .notNull()
            .references(() => publisher.publisherId),
        seq: bigint('seq', { mode: 'number' }).notNull(),
        observedAt: timestamp('observed_at', { withTimezone: true }).notNull(),
        signingKey: text('signing_key'),
        domain: text('domain'),
        revoked: boolean('revoked').notNull().default(false),
        manifestHex: text('manifest_hex').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.publisherId, t.seq] }),
        check('publisher_manifest_revoked_shape', sql`${t.revoked} = false or ${t.signingKey} is null`),
    ],
);

export const unlList = pgTable(
    'unl_list',
    {
        publisherId: text('publisher_id')
            .notNull()
            .references(() => publisher.publisherId),
        listSequence: bigint('list_sequence', { mode: 'number' }).notNull(),
        version: integer('version').notNull(),
        sourceUri: text('source_uri').notNull(),
        effectiveTime: timestamp('effective_time', { withTimezone: true }),
        expirationTime: timestamp('expiration_time', { withTimezone: true }).notNull(),
        acceptedAt: timestamp('accepted_at', { withTimezone: true }).notNull(),
        blob: text('blob').notNull(),
        blobSha256: text('blob_sha256').notNull(),
        signature: text('signature').notNull(),
        publisherManifestSeq: bigint('publisher_manifest_seq', { mode: 'number' }).notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.publisherId, t.listSequence] }),
        foreignKey({
            columns: [t.publisherId, t.publisherManifestSeq],
            foreignColumns: [publisherManifest.publisherId, publisherManifest.seq],
        }),
        uniqueIndex('unl_list_blob_unique').on(sql`sha256(${t.publisherId}::bytea)`, t.blobSha256),
        index('unl_list_window_idx').on(t.publisherId, t.effectiveTime, t.expirationTime),
        check('unl_list_version_check', sql`${t.version} in (1, 2)`),
        check(
            'unl_list_expiration_after_effective',
            sql`${t.effectiveTime} is null or ${t.expirationTime} > ${t.effectiveTime}`,
        ),
    ],
);

export const unlListEntry = pgTable(
    'unl_list_entry',
    {
        id: bigserial('id', { mode: 'number' }).primaryKey(),
        publisherId: text('publisher_id').notNull(),
        listSequence: bigint('list_sequence', { mode: 'number' }).notNull(),
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        // Null when the list entry carried no embedded manifest (optional on the wire). When
        // present, the composite FK guarantees the claimed manifest evidence actually exists.
        validatorManifestSeq: bigint('validator_manifest_seq', { mode: 'number' }),
    },
    (t) => [
        // Keep full identity and FK values; the digest bounds this compound index for ML-DSA keys.
        uniqueIndex('unl_list_entry_identity').on(
            t.publisherId,
            t.listSequence,
            sql`sha256(${t.validatorMasterKey}::bytea)`,
        ),
        foreignKey({
            columns: [t.publisherId, t.listSequence],
            foreignColumns: [unlList.publisherId, unlList.listSequence],
        }),
        foreignKey({
            columns: [t.validatorMasterKey, t.validatorManifestSeq],
            foreignColumns: [manifest.masterKey, manifest.seq],
        }),
        index('unl_list_entry_validator_idx').on(t.validatorMasterKey),
    ],
);

// The three *_current views pin one shared reading of "a publisher's current list": the accepted
// row with the highest list_sequence, regardless of expiry. Grafana dashboards and alert rules
// read these views instead of re-deriving membership, so changing the rule (for example honoring
// expiration_time) is one change here, not one per embedded query. Each definition builds its own
// latest-sequence subquery so the views stay self-contained and generated migrations never depend
// on view creation order.

/** The current list per publisher. Payload columns (blob, signature) are intentionally omitted. */
export const unlListCurrent = pgView('unl_list_current').as((qb) =>
    qb
        .selectDistinctOn([unlList.publisherId], {
            publisherId: unlList.publisherId,
            listSequence: unlList.listSequence,
            version: unlList.version,
            sourceUri: unlList.sourceUri,
            effectiveTime: unlList.effectiveTime,
            expirationTime: unlList.expirationTime,
            acceptedAt: unlList.acceptedAt,
            publisherManifestSeq: unlList.publisherManifestSeq,
        })
        .from(unlList)
        .orderBy(unlList.publisherId, desc(unlList.listSequence)),
);

/** The entries of each publisher's current list. */
export const unlListEntryCurrent = pgView('unl_list_entry_current').as((qb) => {
    // Plain-column subquery on purpose: drizzle serializes an aliased aggregate (max(...).as(...))
    // unqualified inside the join condition, which is ambiguous against unl_list_entry columns.
    const latest = qb
        .selectDistinctOn([unlList.publisherId], {
            publisherId: unlList.publisherId,
            listSequence: unlList.listSequence,
        })
        .from(unlList)
        .orderBy(unlList.publisherId, desc(unlList.listSequence))
        .as('latest');
    return qb
        .select({
            publisherId: unlListEntry.publisherId,
            listSequence: unlListEntry.listSequence,
            validatorMasterKey: unlListEntry.validatorMasterKey,
            validatorManifestSeq: unlListEntry.validatorManifestSeq,
        })
        .from(unlListEntry)
        .innerJoin(
            latest,
            and(eq(unlListEntry.publisherId, latest.publisherId), eq(unlListEntry.listSequence, latest.listSequence)),
        );
});

/** The observer's current trusted-validator set: the union of every publisher's current list. */
export const unlValidatorCurrent = pgView('unl_validator_current').as((qb) => {
    const latest = qb
        .selectDistinctOn([unlList.publisherId], {
            publisherId: unlList.publisherId,
            listSequence: unlList.listSequence,
        })
        .from(unlList)
        .orderBy(unlList.publisherId, desc(unlList.listSequence))
        .as('latest');
    return qb
        .selectDistinct({ validatorMasterKey: unlListEntry.validatorMasterKey })
        .from(unlListEntry)
        .innerJoin(
            latest,
            and(eq(unlListEntry.publisherId, latest.publisherId), eq(unlListEntry.listSequence, latest.listSequence)),
        );
});

// A validator appears at most once in the on-ledger NegativeUNL object, so at most one interval
// may be open at a time. The partial unique index enforces that rule and lets the writer
// close the open interval by (validator) alone.
export const negativeUnl = pgTable(
    'negative_unl',
    {
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        disabledFromIndex: bigint('disabled_from_index', { mode: 'number' }).notNull(),
        disabledToIndex: bigint('disabled_to_index', { mode: 'number' }), // null = still disabled
        disabledToTime: timestamp('disabled_to_time', { withTimezone: true }),
    },
    (t) => [
        primaryKey({ columns: [t.validatorMasterKey, t.disabledFromIndex] }),
        uniqueIndex('negative_unl_one_open').on(t.validatorMasterKey).where(isNull(t.disabledToIndex)),
        // A close must not run backwards. A stale or duplicate close fails loudly here.
        check(
            'negative_unl_disabled_from_index_safe_positive',
            sql`${t.disabledFromIndex} > 0 and ${t.disabledFromIndex} <= ${maxSafeIntegerSql}`,
        ),
        check(
            'negative_unl_disabled_to_index_safe_positive',
            sql`${t.disabledToIndex} is null or (${t.disabledToIndex} > 0 and ${t.disabledToIndex} <= ${maxSafeIntegerSql})`,
        ),
        check(
            'negative_unl_interval_order',
            sql`${t.disabledToIndex} is null or ${t.disabledToIndex} >= ${t.disabledFromIndex}`,
        ),
        check(
            'negative_unl_close_time_lifecycle',
            sql`${t.disabledToIndex} is not null or ${t.disabledToTime} is null`,
        ),
    ],
);
