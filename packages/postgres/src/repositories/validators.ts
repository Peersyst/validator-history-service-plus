import {
    keepEarliestFirstSeenByKey,
    ledgerHashToString,
    ledgerIndexToNumber,
    validatorPublicKeyToString,
    type ManifestObservation,
    type ValidationObservation,
} from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { manifest, validation, validator, validatorStatus } from '../schema/index.ts';

// Row and operation types
//
export type ValidatorInsert = typeof validator.$inferInsert;
export type ValidationInsert = typeof validation.$inferInsert;
export type ValidatorStatusInsert = typeof validatorStatus.$inferInsert;
export type ManifestInsert = typeof manifest.$inferInsert;

// Persistence projections
//
/** Persistence projection: a domain validation observation to its `validation` insert row. */
export function toValidationRow(v: ValidationObservation): ValidationInsert {
    return {
        validatorMasterKey: v.validatorMasterKey,
        ledgerIndex: ledgerIndexToNumber(v.ledgerIndex),
        ledgerHash: ledgerHashToString(v.ledgerHash),
        status: v.status,
        signingTime: v.signingTime ?? null,
        arrivalTime: v.arrivalTime,
    };
}

/**
 * Persistence projection: the validator identity anchors implied by a batch of validations. The
 * rule that a key's anchor time is its earliest observation lives in the domain
 * ({@link keepEarliestFirstSeenByKey}). This projects those identity anchors to `validator` insert rows.
 */
export function toValidatorAnchors(vs: readonly ValidationObservation[]): ValidatorInsert[] {
    return [
        ...keepEarliestFirstSeenByKey(
            vs.map((v) => ({ masterKey: v.validatorMasterKey, firstSeen: v.arrivalTime })),
            (i) => i.masterKey,
        ),
    ];
}

/** Persistence projection: a domain manifest observation to its `manifest` changelog row. */
export function toManifestRow(o: ManifestObservation): ManifestInsert {
    return {
        masterKey: validatorPublicKeyToString(o.masterKey),
        seq: o.seq,
        observedAt: o.observedAt,
        signingKey: o.signingKey === null ? null : validatorPublicKeyToString(o.signingKey),
        domain: o.domain,
        revoked: o.revoked,
    };
}

/** Persistence projection: the validator identity anchors implied by a batch of manifests. */
export function toManifestValidatorAnchors(ms: readonly ManifestObservation[]): ValidatorInsert[] {
    return [
        ...keepEarliestFirstSeenByKey(
            ms.map((m) => ({ masterKey: validatorPublicKeyToString(m.masterKey), firstSeen: m.observedAt })),
            (i) => i.masterKey,
        ),
    ];
}

// Primitive writes
//
export async function insertValidatorIdentities(db: Db, rows: ValidatorInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(validator).values(rows).onConflictDoNothing();
}

export async function appendValidatorStatus(db: Db, rows: ValidatorStatusInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(validatorStatus).values(rows).onConflictDoNothing();
}

export async function appendManifests(db: Db, rows: ManifestInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(manifest).values(rows).onConflictDoNothing();
}

export async function insertValidations(db: Db, rows: ValidationInsert[]): Promise<void> {
    const deduped = mergeValidations(rows);
    if (deduped.length === 0) return;
    await db
        .insert(validation)
        .values(deduped)
        // Persisted-row half of the "full beats partial" rule (mergeValidations is the in-batch
        // half): promote a stored partial to full and adopt the full row's signing/arrival times.
        .onConflictDoUpdate({
            target: [validation.validatorMasterKey, validation.ledgerIndex, validation.ledgerHash],
            set: {
                status: sql`case when ${validation.status} = 'full' or excluded.status = 'full' then 'full' else ${validation.status} end`,
                signingTime: sql`case when ${validation.status} = 'partial' and excluded.status = 'full' then excluded.signing_time else ${validation.signingTime} end`,
                arrivalTime: sql`case when ${validation.status} = 'partial' and excluded.status = 'full' then excluded.arrival_time else ${validation.arrivalTime} end`,
            },
        });
}

// Write workflows and state transitions
//
export async function recordValidationObservations(
    db: Db,
    observations: readonly ValidationObservation[],
): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        await insertValidatorIdentities(tx, toValidatorAnchors(observations));
        await insertValidations(tx, observations.map(toValidationRow));
    });
}

/**
 * Apply one batch of stream manifests: anchor validator identities, then append the manifest
 * changelog rows. Replay stays idempotent on the `(master_key, seq)` primary key, and revocation
 * manifests store `signing_key = null` with `revoked = true`.
 */
export async function recordManifestObservations(db: Db, observations: readonly ManifestObservation[]): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        await insertValidatorIdentities(tx, toManifestValidatorAnchors(observations));
        await appendManifests(tx, observations.map(toManifestRow));
    });
}

// Private row builders and merge rules
//
// In-batch half of the "full beats partial" rule (the onConflictDoUpdate in insertValidations is the
// persisted-row half). TS is the source of truth. In-batch fold and persisted-row merge are two
// scopes of one rule. The rule must remain a commutative, idempotent fold so two-stage application
// is order-independent. The generated SQL migration is not hand-edited. Pinned by the "promotes
// partial to full" and "folds in-batch duplicates" tests.
function mergeValidations(rows: ValidationInsert[]): ValidationInsert[] {
    const merged = new Map<string, ValidationInsert>();
    for (const row of rows) {
        const key = `${row.validatorMasterKey}\0${row.ledgerIndex}\0${row.ledgerHash}`;
        const existing = merged.get(key);
        if (existing === undefined) {
            merged.set(key, { ...row });
            continue;
        }
        if (existing.status === 'partial' && row.status === 'full') {
            merged.set(key, { ...row });
        }
    }
    return Array.from(merged.values());
}
