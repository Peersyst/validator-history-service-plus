import { pgTable, text, bigint, timestamp, primaryKey, foreignKey, uniqueIndex, check } from 'drizzle-orm/pg-core';
import { sql } from 'drizzle-orm';
import { validator } from './validators.ts';

export const publisher = pgTable('publisher', {
    publisherId: text('publisher_id').primaryKey(),
    uri: text('uri'),
    name: text('name'),
});

export const unlList = pgTable(
    'unl_list',
    {
        publisherId: text('publisher_id')
            .notNull()
            .references(() => publisher.publisherId),
        listSequence: bigint('list_sequence', { mode: 'number' }).notNull(),
        effectiveTime: timestamp('effective_time', { withTimezone: true }),
        expirationTime: timestamp('expiration_time', { withTimezone: true }),
        acceptedAt: timestamp('accepted_at', { withTimezone: true }).notNull(),
    },
    (t) => [primaryKey({ columns: [t.publisherId, t.listSequence] })],
);

export const unlListEntry = pgTable(
    'unl_list_entry',
    {
        publisherId: text('publisher_id').notNull(),
        listSequence: bigint('list_sequence', { mode: 'number' }).notNull(),
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
    },
    (t) => [
        primaryKey({ columns: [t.publisherId, t.listSequence, t.validatorMasterKey] }),
        foreignKey({
            columns: [t.publisherId, t.listSequence],
            foreignColumns: [unlList.publisherId, unlList.listSequence],
        }),
    ],
);

// A validator appears at most once in the on-ledger NegativeUNL object, so at most one interval
// may be open at a time. The partial unique index enforces that invariant and lets the writer
// close the open interval by (validator) alone.
export const negativeUnl = pgTable(
    'negative_unl',
    {
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        disabledFromIndex: bigint('disabled_from_index', { mode: 'number' }).notNull(),
        disabledFromTime: timestamp('disabled_from_time', { withTimezone: true }),
        disabledToIndex: bigint('disabled_to_index', { mode: 'number' }), // null = still disabled
        disabledToTime: timestamp('disabled_to_time', { withTimezone: true }),
    },
    (t) => [
        primaryKey({ columns: [t.validatorMasterKey, t.disabledFromIndex] }),
        uniqueIndex('negative_unl_one_open')
            .on(t.validatorMasterKey)
            .where(sql`${t.disabledToIndex} is null`),
        // A close must not run backwards. A stale or duplicate close fails loudly here.
        check(
            'negative_unl_interval_order',
            sql`${t.disabledToIndex} is null or ${t.disabledToIndex} >= ${t.disabledFromIndex}`,
        ),
    ],
);
