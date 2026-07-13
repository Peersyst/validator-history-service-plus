import {
    Result,
    decideValidatorStatusTransitions,
    keepEarliestFirstSeenByKey,
    ledgerHashToString,
    ledgerIndexToNumber,
    parseLedgerIndex,
    parseValidatorMasterPublicKey,
    parseXrplServerVersion,
    validatorMasterPublicKeyToString,
    xrplServerVersionToString,
    type LedgerIndex,
    type ValidationObservation,
    type ValidatorMasterPublicKey,
    type ValidatorStatusCurrent,
    type ValidatorStatusObservation,
    type ValidatorStatusTransition,
    type XrplServerVersion,
} from '@vhs-plus/domain';
import {
    IdentityIngestionEventReason,
    identityIngestionRejection,
    validationRetentionRejection,
    type CollectorEvent,
} from '@vhs-plus/facts';
import { and, desc, inArray, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { validationPartitionDdl, validationPartitionName, validationPartitionStart } from '../partitioning.ts';
import { validation, validator, validatorStatus } from '../schema/index.ts';
import { partitionByPersistedConflict } from './conflict-partition.ts';
import { recordCollectorEvents } from './ops.ts';
import { acquireValidationRetentionSharedLock, loadValidationRawFloor } from './validation-retention.ts';

// Row and operation types
//
export type ValidatorInsert = typeof validator.$inferInsert;
export type ValidationInsert = typeof validation.$inferInsert;
export type ValidatorStatusInsert = typeof validatorStatus.$inferInsert;

/** Time context for a validation admission batch, read once by the caller's injected clock. */
export interface ValidationAdmissionOptions {
    readonly observedAt: Date;
}

// Persistence projections
//
/** Persistence projection: a domain validation observation to its `validation` insert row. */
export function toValidationRow(v: ValidationObservation): ValidationInsert {
    return {
        validatorMasterKey: validatorMasterPublicKeyToString(v.validatorMasterKey),
        ledgerIndex: ledgerIndexToNumber(v.ledgerIndex),
        ledgerHash: ledgerHashToString(v.ledgerHash),
        status: v.status,
        signingTime: v.signingTime,
        arrivalTime: v.arrivalTime,
    };
}

/**
 * Persistence projection: validator identity anchors implied by observations. The rule that a key's
 * anchor time is its earliest observation lives in the domain ({@link keepEarliestFirstSeenByKey}).
 */
export function toValidatorAnchors(
    observations: readonly { readonly validatorMasterKey: ValidatorMasterPublicKey; readonly observedAt: Date }[],
): ValidatorInsert[] {
    return [
        ...keepEarliestFirstSeenByKey(
            observations.map((o) => ({
                masterKey: validatorMasterPublicKeyToString(o.validatorMasterKey),
                firstSeen: o.observedAt,
            })),
            (i) => i.masterKey,
        ),
    ];
}

/** Persistence projection: the validator identity anchors implied by a batch of validations. */
export function toValidationValidatorAnchors(vs: readonly ValidationObservation[]): ValidatorInsert[] {
    return toValidatorAnchors(vs.map((v) => ({ validatorMasterKey: v.validatorMasterKey, observedAt: v.arrivalTime })));
}

// Primitive writes
//
export async function insertValidatorIdentities(db: Db, rows: ValidatorInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(validator).values(rows).onConflictDoNothing();
}

/** Admit and merge primitive validation rows behind the shared raw-retention fence. */
export async function insertValidations(
    db: Db,
    rows: readonly ValidationInsert[],
    opts: ValidationAdmissionOptions,
): Promise<void> {
    if (rows.length === 0) return;
    await db.transaction(async (tx) => {
        await acquireValidationRetentionSharedLock(tx);
        const rawFloorLedgerIndex = await loadValidationRawFloor(tx);
        const admission = admitValidationRows(rows, rawFloorLedgerIndex, opts.observedAt);
        await insertRetainedValidations(tx, admission.accepted);
        if (admission.rejection !== null) {
            await recordCollectorEvents(tx, [admission.rejection]);
        }
    });
}

async function insertRetainedValidations(db: Db, rows: readonly ValidationInsert[]): Promise<void> {
    const deduped = mergeValidations(rows);
    if (deduped.length === 0) return;
    // The validation table is range-partitioned on ledger_index, so a covering partition must exist
    // before the insert or Postgres rejects the row. Create them lazily here so the insert never
    // fails for want of a partition.
    await ensureValidationPartitions(
        db,
        deduped.map((row) => row.ledgerIndex),
    );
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
/** Persist a writer batch after applying the shared raw-floor admission decision atomically. */
export async function recordValidationObservations(
    db: Db,
    observations: readonly ValidationObservation[],
    opts: ValidationAdmissionOptions,
): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        await acquireValidationRetentionSharedLock(tx);
        const rawFloorLedgerIndex = await loadValidationRawFloor(tx);
        const acceptedObservations = observations.filter(
            (observation) => ledgerIndexToNumber(observation.ledgerIndex) >= rawFloorLedgerIndex,
        );
        const admission = admitValidationRows(observations.map(toValidationRow), rawFloorLedgerIndex, opts.observedAt);
        await insertValidatorIdentities(tx, toValidationValidatorAnchors(acceptedObservations));
        await insertRetainedValidations(tx, admission.accepted);
        if (admission.rejection !== null) {
            await recordCollectorEvents(tx, [admission.rejection]);
        }
    });
}

/**
 * Apply one batch of validator status observations as a changed-only changelog. The domain decides
 * ({@link decideValidatorStatusTransitions}): observations fold in flag-ledger order, stale flag
 * signals are fenced, only first-or-changed versions become transitions, and same-flag contradictory
 * versions come back as conflicts. This only executes the verdict. Conflicting evidence is recorded
 * as a collector event instead of failing the batch: the writer retries a failed group forever, so a
 * thrown conflict would wedge validator-status persistence.
 */
export async function recordValidatorStatusObservations(
    db: Db,
    observations: readonly ValidatorStatusObservation[],
): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        await insertValidatorIdentities(
            tx,
            toValidatorAnchors(
                observations.map((o) => ({ validatorMasterKey: o.validatorMasterKey, observedAt: o.changedAt })),
            ),
        );
        const keys = [...new Set(observations.map((o) => validatorMasterPublicKeyToString(o.validatorMasterKey)))];
        const latest = await loadLatestValidatorStatuses(tx, keys);
        const decision = decideValidatorStatusTransitions(observations, latest);
        const checked = await rejectConflictingValidatorStatusRows(tx, decision.transitions.map(toValidatorStatusRow));
        if (checked.rows.length > 0) {
            // The precheck records observed contradictions as conflicts; this targetless backstop covers the
            // (master_key, flag_ledger_index) primary key, so the insert itself can never throw on a conflict
            // and wedge the writer's forever-retrying group. First observation wins on any conflict, matching
            // this table's first-evidence-wins semantics. The flag ledger is the row identity now, so two
            // different flag ledgers that share one changed_at both persist.
            await tx.insert(validatorStatus).values(checked.rows).onConflictDoNothing();
        }
        const conflicts = [
            ...decision.conflicts.map(toValidatorStatusRow).map(validatorStatusConflictEvent),
            ...checked.conflicts,
        ];
        if (conflicts.length > 0) {
            await recordCollectorEvents(tx, conflicts);
        }
    });
}

// Private DB helpers
//
/**
 * Create every partition covering a batch's ledger indexes, aligned to {@link VALIDATION_PARTITION_LEDGERS}.
 * The catalog probe is the only cache: nothing is held across calls, so a process restart stays correct
 * because {@link https://www.postgresql.org/docs/current/functions-info.html to_regclass} reads the live
 * catalog. A typical batch spans one partition, so this is one probe and, after warm-up, zero DDL.
 */
async function ensureValidationPartitions(db: Db, ledgerIndexes: readonly number[]): Promise<void> {
    const starts = new Set<number>();
    for (const ledgerIndex of ledgerIndexes) {
        starts.add(validationPartitionStart(ledgerIndex));
    }
    for (const start of starts) {
        const name = validationPartitionName(start);
        const probe = await db.execute(sql`select to_regclass(${`public.${name}`}) as reg`);
        const reg = (probe.rows[0] as { reg: string | null } | undefined)?.reg;
        if (reg != null) continue;
        await db.execute(sql.raw(validationPartitionDdl(start)));
    }
}

async function loadLatestValidatorStatuses(
    db: Db,
    keys: readonly string[],
): Promise<ReadonlyMap<ValidatorMasterPublicKey, ValidatorStatusCurrent>> {
    if (keys.length === 0) {
        return new Map();
    }
    const rows = await db
        .selectDistinctOn([validatorStatus.masterKey], {
            key: validatorStatus.masterKey,
            version: validatorStatus.version,
            flagLedgerIndex: validatorStatus.flagLedgerIndex,
        })
        .from(validatorStatus)
        .where(inArray(validatorStatus.masterKey, keys))
        .orderBy(validatorStatus.masterKey, desc(validatorStatus.flagLedgerIndex));
    return new Map(
        rows.map((row) => [
            parseValidatorMasterKeyOrThrow(row.key),
            {
                version: parseXrplServerVersionOrThrow(row.version),
                flagLedgerIndex: parseLedgerIndexOrThrow(row.flagLedgerIndex),
            },
        ]),
    );
}

/**
 * Partition same-flag contradictions that arrive too late for the domain fold (batch replays across
 * calls, concurrent-writer races), converting them to events instead of letting the insert throw. The
 * shared {@link partitionByPersistedConflict} rule owns the insert-vs-conflict-event-vs-replay decision.
 */
async function rejectConflictingValidatorStatusRows(
    db: Db,
    rows: readonly ValidatorStatusInsert[],
): Promise<{ rows: ValidatorStatusInsert[]; conflicts: CollectorEvent[] }> {
    if (rows.length === 0) {
        return { rows: [], conflicts: [] };
    }
    const masterKeys = [...new Set(rows.map((row) => row.masterKey))];
    const flagLedgerIndexes = [...new Set(rows.map((row) => row.flagLedgerIndex))];
    const existingRows = await db
        .select({
            masterKey: validatorStatus.masterKey,
            version: validatorStatus.version,
            flagLedgerIndex: validatorStatus.flagLedgerIndex,
        })
        .from(validatorStatus)
        .where(
            and(
                inArray(validatorStatus.masterKey, masterKeys),
                inArray(validatorStatus.flagLedgerIndex, flagLedgerIndexes),
            ),
        );
    return partitionByPersistedConflict({
        rows,
        existing: existingRows,
        rowKey: (row) => validatorStatusConflictKey(row.masterKey, row.flagLedgerIndex),
        existingKey: (row) => validatorStatusConflictKey(row.masterKey, row.flagLedgerIndex),
        rowValue: (row) => row.version,
        existingValue: (row) => row.version,
        conflictEvent: validatorStatusConflictEvent,
    });
}

// Private row builders and merge rules
//
/** Persistence projection: a domain status transition to its `validator_status` changelog row. */
function toValidatorStatusRow(transition: ValidatorStatusTransition): ValidatorStatusInsert {
    return {
        masterKey: validatorMasterPublicKeyToString(transition.validatorMasterKey),
        changedAt: transition.changedAt,
        version: xrplServerVersionToString(transition.version),
        flagLedgerIndex: ledgerIndexToNumber(transition.flagLedgerIndex),
    };
}

// Boundary parsers: persisted current-state strings and numbers become branded domain values before
// the fold sees them. An invalid persisted value is an impossible state the observer itself wrote, so
// it throws rather than silently degrading.
function parseValidatorMasterKeyOrThrow(value: string): ValidatorMasterPublicKey {
    const parsed = parseValidatorMasterPublicKey(value);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function parseXrplServerVersionOrThrow(value: string): XrplServerVersion {
    const parsed = parseXrplServerVersion(value);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function parseLedgerIndexOrThrow(value: number): LedgerIndex {
    const parsed = parseLedgerIndex(value);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function validatorStatusConflictEvent(row: ValidatorStatusInsert): CollectorEvent {
    return identityIngestionRejection({
        observedAt: row.changedAt,
        subject: `${row.masterKey}#${row.flagLedgerIndex}`,
        reason: IdentityIngestionEventReason.validatorStatusConflict,
    });
}

function validatorStatusConflictKey(masterKey: string, flagLedgerIndex: number): string {
    return `${masterKey}\0${flagLedgerIndex}`;
}

// In-batch half of the "full beats partial" rule (the onConflictDoUpdate in insertValidations is the
// persisted-row half). TS is the source of truth. In-batch fold and persisted-row merge are two
// scopes of one rule. The rule must remain a commutative, idempotent fold so two-stage application
// is order-independent. The generated SQL migration is not hand-edited. Pinned by the "promotes
// partial to full" and "folds in-batch duplicates" tests.
function mergeValidations(rows: readonly ValidationInsert[]): ValidationInsert[] {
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

function admitValidationRows(
    rows: readonly ValidationInsert[],
    rawFloorLedgerIndex: number,
    observedAt: Date,
): { readonly accepted: ValidationInsert[]; readonly rejection: CollectorEvent | null } {
    const accepted: ValidationInsert[] = [];
    let rejectedCount = 0;
    let highestRejectedLedgerIndex = 0;
    for (const row of rows) {
        if (row.ledgerIndex >= rawFloorLedgerIndex) {
            accepted.push(row);
            continue;
        }
        rejectedCount += 1;
        highestRejectedLedgerIndex = Math.max(highestRejectedLedgerIndex, row.ledgerIndex);
    }
    if (rejectedCount === 0) {
        return { accepted, rejection: null };
    }

    const parsedLedgerIndex = parseLedgerIndex(highestRejectedLedgerIndex);
    if (Result.isError(parsedLedgerIndex)) {
        throw new Error('validation admission produced an invalid rejected ledger index');
    }
    return {
        accepted,
        rejection: validationRetentionRejection({
            observedAt,
            ledgerIndex: parsedLedgerIndex.value,
            count: rejectedCount,
        }),
    };
}
