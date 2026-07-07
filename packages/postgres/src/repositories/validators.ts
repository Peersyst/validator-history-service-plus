import {
    decideValidatorStatusTransitions,
    keepEarliestFirstSeenByKey,
    ledgerHashToString,
    ledgerIndexToNumber,
    manifestSequenceToNumber,
    validatorMasterPublicKeyToString,
    validatorSigningPublicKeyToString,
    type ManifestObservation,
    type ValidationObservation,
    type ValidatorMasterPublicKey,
    type ValidatorStatusCurrent,
    type ValidatorStatusObservation,
    type ValidatorStatusTransition,
} from '@vhs-plus/domain';
import { IdentityIngestionEventReason, identityIngestionRejection, type CollectorEvent } from '@vhs-plus/facts';
import { and, desc, inArray, isNotNull, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { validationPartitionDdl, validationPartitionName, validationPartitionStart } from '../partitioning.ts';
import { manifest, validation, validator, validatorStatus } from '../schema/index.ts';
import { recordCollectorEvents } from './ops.ts';

// Row and operation types
//
export type ValidatorInsert = typeof validator.$inferInsert;
export type ValidationInsert = typeof validation.$inferInsert;
export type ValidatorStatusInsert = typeof validatorStatus.$inferInsert;
export type ManifestInsert = typeof manifest.$inferInsert;

export interface AppendManifestsResult {
    readonly accepted: readonly ManifestInsert[];
    readonly conflicted: readonly ManifestInsert[];
}

export interface SigningKeyResolverSnapshotRow {
    readonly signingKey: string | null;
    readonly masterKey: string;
    readonly seq: number;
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

/** Persistence projection: a domain manifest observation to its `manifest` changelog row. */
export function toManifestRow(o: ManifestObservation): ManifestInsert {
    return {
        masterKey: validatorMasterPublicKeyToString(o.masterKey),
        seq: manifestSequenceToNumber(o.seq),
        observedAt: o.observedAt,
        signingKey: o.signingKey === null ? null : validatorSigningPublicKeyToString(o.signingKey),
        domain: o.domain,
        revoked: o.revoked,
        manifestHex: o.manifestHex ?? null,
    };
}

// Postgres caps one statement at 65535 bind parameters, and the writer sends a same-table batch as a
// single multi-row INSERT, so (columns per row) x (rows) must stay under that cap. The widest queued
// fact insert row is toManifestRow at WIDEST_FACT_ROW_COLUMNS columns, so this bounds how many rows one
// INSERT may carry. Update WIDEST_FACT_ROW_COLUMNS if any queued fact insert projection gains columns.
const WIDEST_FACT_ROW_COLUMNS = 7;
export const MAX_FACT_ROWS_PER_INSERT = Math.floor(65535 / WIDEST_FACT_ROW_COLUMNS);

/** Persistence projection: the validator identity anchors implied by a batch of manifests. */
export function toManifestValidatorAnchors(ms: readonly ManifestObservation[]): ValidatorInsert[] {
    return toValidatorAnchors(ms.map((m) => ({ validatorMasterKey: m.masterKey, observedAt: m.observedAt })));
}

// Primitive writes
//
export async function insertValidatorIdentities(db: Db, rows: ValidatorInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(validator).values(rows).onConflictDoNothing();
}

export async function insertValidations(db: Db, rows: ValidationInsert[]): Promise<void> {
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
/**
 * Append manifest changelog rows. Conflicting evidence for a persisted `(master_key, seq)` must not
 * fail the batch: the writer retries a failed group forever, so one bad row would wedge manifest
 * persistence. In-batch duplicates are folded first (a multi-row `ON CONFLICT DO UPDATE` with
 * duplicate arbiter keys is a PostgreSQL cardinality violation), then the replay predicate rides the
 * conflict branch itself so a concurrent writer cannot slip conflicting evidence past a pre-check.
 * Rows that hit conflict and fail the predicate are quarantined as collector events, with one
 * exception: verified evidence (non-null manifest hex) supersedes a persisted blobless claim rather
 * than being quarantined by it. The result splits original input rows by accepted or replayed
 * evidence versus conflicted evidence.
 */
export async function appendManifests(db: Db, rows: ManifestInsert[]): Promise<AppendManifestsResult> {
    if (rows.length === 0) return { accepted: [], conflicted: [] };
    const folded = foldManifestRows(rows);
    const conflicts = [...folded.conflicts];
    const writtenKeys = new Set<string>();
    const persistedConflictKeys = new Set<string>();
    if (folded.rows.length > 0) {
        const written = await db
            .insert(manifest)
            .values(folded.rows)
            .onConflictDoUpdate({
                target: [manifest.masterKey, manifest.seq],
                // Verified beats unverified: when the persisted row is a blobless relayed claim and
                // the incoming row was decoded from a signature-verified blob, the incoming evidence
                // is authoritative; otherwise only an exact replay may coalesce in the blob hex.
                // observed_at needs a stricter supersede guard than its sibling fields. The sibling
                // fields can key their supersede on nullity alone because a pure replay leaves their
                // values identical either way, but observed_at genuinely differs: a supersede adopts
                // the verified evidence's sighting (the quarantined claim's timestamp leaves with the
                // claim) only when the identity fields actually diverge, while a replay (matching
                // fields, incoming blob just coalescing in) keeps the earliest sighting via least(...).
                // That extra divergence check makes the final row order-independent across batches,
                // matching the replay-vs-supersede split in foldManifestRows.
                set: {
                    signingKey: sql`case when ${manifest.manifestHex} is null and excluded.manifest_hex is not null then excluded.signing_key else ${manifest.signingKey} end`,
                    domain: sql`case when ${manifest.manifestHex} is null and excluded.manifest_hex is not null then excluded.domain else ${manifest.domain} end`,
                    revoked: sql`case when ${manifest.manifestHex} is null and excluded.manifest_hex is not null then excluded.revoked else ${manifest.revoked} end`,
                    manifestHex: sql`coalesce(${manifest.manifestHex}, excluded.manifest_hex)`,
                    observedAt: sql`case when ${manifest.manifestHex} is null and excluded.manifest_hex is not null
                        and (${manifest.signingKey} is distinct from excluded.signing_key
                            or ${manifest.domain} is distinct from excluded.domain
                            or ${manifest.revoked} <> excluded.revoked)
                        then excluded.observed_at else least(${manifest.observedAt}, excluded.observed_at) end`,
                },
                setWhere: sql`(${manifest.signingKey} is not distinct from excluded.signing_key
                    and ${manifest.domain} is not distinct from excluded.domain
                    and ${manifest.revoked} = excluded.revoked
                    and (${manifest.manifestHex} is null or excluded.manifest_hex is null or ${manifest.manifestHex} = excluded.manifest_hex))
                    or (${manifest.manifestHex} is null and excluded.manifest_hex is not null)`,
            })
            .returning({ masterKey: manifest.masterKey, seq: manifest.seq });
        for (const row of written) {
            writtenKeys.add(manifestRowKey(row.masterKey, row.seq));
        }
        for (const row of folded.rows) {
            const key = manifestRowKey(row.masterKey, row.seq);
            if (writtenKeys.has(key)) {
                continue;
            }
            persistedConflictKeys.add(key);
            conflicts.push(row);
        }
    }
    await quarantine(
        db,
        conflicts.map((row) =>
            identityIngestionRejection({
                observedAt: row.observedAt,
                subject: `${row.masterKey}#${row.seq}`,
                reason: IdentityIngestionEventReason.manifestConflict,
            }),
        ),
    );
    const inBatchConflictRows = new Set(folded.conflicts);
    return {
        accepted: rows.filter(
            (row) => !inBatchConflictRows.has(row) && writtenKeys.has(manifestRowKey(row.masterKey, row.seq)),
        ),
        conflicted: rows.filter(
            (row) => inBatchConflictRows.has(row) || persistedConflictKeys.has(manifestRowKey(row.masterKey, row.seq)),
        ),
    };
}

export async function recordValidationObservations(
    db: Db,
    observations: readonly ValidationObservation[],
): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        await insertValidatorIdentities(tx, toValidationValidatorAnchors(observations));
        await insertValidations(tx, observations.map(toValidationRow));
    });
}

/**
 * Apply one batch of validator status observations as a changed-only changelog. The domain decides
 * ({@link decideValidatorStatusTransitions}): observations fold in flag-ledger order, stale flag
 * signals are fenced, only first-or-changed versions become transitions, and same-flag contradictory
 * versions come back as conflicts. This only executes the verdict. Conflicting evidence is quarantined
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
            // The precheck quarantines observed contradictions; this targetless backstop covers both the
            // (master_key, changed_at) primary key and the validator_status_one_per_flag unique index, so the
            // insert itself can never throw on a conflict and wedge the writer's forever-retrying group.
            // First observation wins on any conflict, matching this table's first-evidence-wins semantics.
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

// Public reads
//
/**
 * Load the latest signature-verified manifest row per master for app cache warm-up, including
 * revoked or signing-key-less rows. Those still carry a seq fence: dropping them would let a
 * replayed older manifest re-poison attribution for a revoked master after a restart. This is a
 * public snapshot read that seeds a boot-time cache and decides no writes.
 */
export async function loadSigningKeyResolverSnapshot(db: Db): Promise<SigningKeyResolverSnapshotRow[]> {
    const latestByMaster = await db
        .selectDistinctOn([manifest.masterKey], {
            masterKey: manifest.masterKey,
            signingKey: manifest.signingKey,
            seq: manifest.seq,
        })
        .from(manifest)
        .where(isNotNull(manifest.manifestHex))
        .orderBy(manifest.masterKey, desc(manifest.seq));

    return latestByMaster.map((row) => ({ masterKey: row.masterKey, signingKey: row.signingKey, seq: row.seq }));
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
): Promise<ReadonlyMap<string, ValidatorStatusCurrent>> {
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
    return new Map(rows.map((row) => [row.key, { version: row.version, flagLedgerIndex: row.flagLedgerIndex }]));
}

/**
 * Observability backstop for same-flag contradictions the domain fold could not see: batch replays
 * across calls and concurrent-writer races. The domain owns the same-flag first-evidence-wins verdict
 * (it quarantines against persisted evidence too, since it owns batch memory); this only converts what
 * arrives too late for the fold into quarantine events instead of letting the insert throw.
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
    const existing = new Map(
        existingRows.map((row) => [validatorStatusConflictKey(row.masterKey, row.flagLedgerIndex), row.version]),
    );
    const insertRows: ValidatorStatusInsert[] = [];
    const conflicts: CollectorEvent[] = [];
    for (const row of rows) {
        const key = validatorStatusConflictKey(row.masterKey, row.flagLedgerIndex);
        const existingVersion = existing.get(key);
        if (existingVersion === undefined) {
            insertRows.push(row);
            continue;
        }
        if (existingVersion !== row.version) {
            conflicts.push(validatorStatusConflictEvent(row));
        }
    }
    return { rows: insertRows, conflicts };
}

async function quarantine(db: Db, events: readonly CollectorEvent[]): Promise<void> {
    if (events.length === 0) return;
    await recordCollectorEvents(db, events);
}

// Private row builders and merge rules
//
/** Persistence projection: a domain status transition to its `validator_status` changelog row. */
function toValidatorStatusRow(transition: ValidatorStatusTransition): ValidatorStatusInsert {
    return {
        masterKey: transition.validatorMasterKey,
        changedAt: transition.changedAt,
        version: transition.version,
        flagLedgerIndex: transition.flagLedgerIndex,
    };
}

function validatorStatusConflictEvent(row: ValidatorStatusInsert): CollectorEvent {
    return identityIngestionRejection({
        observedAt: row.changedAt,
        subject: `${row.masterKey}#${row.flagLedgerIndex}`,
        reason: IdentityIngestionEventReason.validatorStatusConflict,
    });
}

/**
 * Fold one batch by `(masterKey, seq)`. Exact replays collapse to one row (a null and a non-null
 * `manifestHex` merge to the non-null one, keeping the earliest `observedAt`). Rows carrying
 * different evidence for the same key are conflicts: the first-observed row stays the insert
 * candidate and later conflicting rows are quarantined, except that verified evidence (non-null
 * `manifestHex`, decoded from a signature-checked blob) supersedes a blobless relayed claim, so an
 * untrusted peer's claim can never block authentic evidence. The two-stage twin of this rule is the
 * `onConflictDoUpdate` in `appendManifests`; both must stay order-independent in the final row.
 */
function foldManifestRows(rows: readonly ManifestInsert[]): { rows: ManifestInsert[]; conflicts: ManifestInsert[] } {
    const folded = new Map<string, ManifestInsert>();
    // The original input rows each folded candidate descends from (the first row plus its exact
    // replays): a supersede must quarantine all of them, and conflicts must carry input row
    // references because the accepted/conflicted split in appendManifests compares by identity.
    const representatives = new Map<string, ManifestInsert[]>();
    const conflicts: ManifestInsert[] = [];
    for (const row of rows) {
        const key = manifestRowKey(row.masterKey, row.seq);
        const existing = folded.get(key);
        if (existing === undefined) {
            folded.set(key, { ...row });
            representatives.set(key, [row]);
            continue;
        }
        const existingHex = existing.manifestHex ?? null;
        const rowHex = row.manifestHex ?? null;
        const replay =
            (existing.signingKey ?? null) === (row.signingKey ?? null) &&
            (existing.domain ?? null) === (row.domain ?? null) &&
            existing.revoked === row.revoked &&
            (existingHex === null || rowHex === null || existingHex === rowHex);
        if (!replay) {
            if (existingHex === null && rowHex !== null) {
                conflicts.push(...(representatives.get(key) ?? []));
                folded.set(key, { ...row });
                representatives.set(key, [row]);
                continue;
            }
            conflicts.push(row);
            continue;
        }
        representatives.get(key)?.push(row);
        folded.set(key, {
            ...existing,
            manifestHex: existingHex ?? rowHex,
            observedAt: row.observedAt < existing.observedAt ? row.observedAt : existing.observedAt,
        });
    }
    return { rows: Array.from(folded.values()), conflicts };
}

function manifestRowKey(masterKey: string, seq: number): string {
    return `${masterKey}\0${seq}`;
}

function validatorStatusConflictKey(masterKey: string, flagLedgerIndex: number): string {
    return `${masterKey}\0${flagLedgerIndex}`;
}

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
