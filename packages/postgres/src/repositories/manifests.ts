import {
    manifestSequenceToNumber,
    validatorMasterPublicKeyToString,
    validatorSigningPublicKeyToString,
    type ManifestObservation,
} from '@vhs-plus/domain';
import { IdentityIngestionEventReason, identityIngestionRejection, type CollectorEvent } from '@vhs-plus/facts';
import { and, desc, inArray, isNotNull, isNull, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { manifest } from '../schema/index.ts';
import { recordCollectorEvents } from './ops.ts';
import { insertValidatorIdentities, toValidatorAnchors, type ValidatorInsert } from './validators.ts';

// Row and operation types
//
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

// A persisted blobless manifest claim, pre-read for observability before a cross-batch verified
// supersede overwrites it, so the displaced identity's sighting can still leave a quarantine event.
interface PersistedManifestClaim {
    readonly masterKey: string;
    readonly seq: number;
    readonly signingKey: string | null;
    readonly domain: string | null;
    readonly revoked: boolean;
    readonly observedAt: Date;
}

// Persistence projections
//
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

/** Persistence projection: the validator identity anchors implied by a batch of manifests. */
export function toManifestValidatorAnchors(ms: readonly ManifestObservation[]): ValidatorInsert[] {
    return toValidatorAnchors(ms.map((m) => ({ validatorMasterKey: m.masterKey, observedAt: m.observedAt })));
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
 * than being quarantined by it. That cross-batch supersede in turn quarantines the displaced persisted
 * claim as a manifest_conflict event carrying the claim's own sighting, so a silently overwritten
 * changelog fact is as loud as the in-batch quarantine in foldManifestRows. The claim is pre-read
 * before the upsert for observability only: the conflict-branch predicate stays the persistence gate
 * and writtenKeys confirms the row was actually taken, so a concurrent-writer race can at most miss an
 * event, never corrupt the row. The result splits original input rows by accepted or replayed evidence
 * versus conflicted evidence; the displaced persisted claim was never an input row, so it changes
 * neither side of that split.
 */
export async function appendManifests(db: Db, rows: ManifestInsert[]): Promise<AppendManifestsResult> {
    if (rows.length === 0) return { accepted: [], conflicted: [] };
    const folded = foldManifestRows(rows);
    const conflicts = [...folded.conflicts];
    const writtenKeys = new Set<string>();
    const persistedConflictKeys = new Set<string>();
    const supersededClaimEvents: CollectorEvent[] = [];
    if (folded.rows.length > 0) {
        // Snapshot the persisted blobless claims a verified supersede in this batch would silently
        // overwrite, read before the upsert so the displaced claim's sighting can leave a quarantine
        // event behind. Observability only: the upsert's conflict-branch predicate is the persistence
        // gate, so a stale snapshot from a concurrent-writer race can at most miss an event.
        const verifiedRows = folded.rows.filter((row) => (row.manifestHex ?? null) !== null);
        const supersedableClaims = await loadSupersedableManifestClaims(db, verifiedRows);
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
        const verifiedByKey = new Map(verifiedRows.map((row) => [manifestRowKey(row.masterKey, row.seq), row]));
        for (const claim of supersedableClaims) {
            const key = manifestRowKey(claim.masterKey, claim.seq);
            const verified = verifiedByKey.get(key);
            // Quarantine a displaced claim only when the upsert actually took the row (writtenKeys) and
            // the incoming identity diverged from it. A matching-field replay just coalesced the blob in
            // and left the claim's identity intact, so it is not a conflict and leaves no event.
            if (verified === undefined || !writtenKeys.has(key)) continue;
            if (!manifestClaimDiverges(claim, verified)) continue;
            supersededClaimEvents.push(
                identityIngestionRejection({
                    observedAt: claim.observedAt,
                    subject: `${claim.masterKey}#${claim.seq}`,
                    reason: IdentityIngestionEventReason.manifestConflict,
                }),
            );
        }
    }
    await quarantine(db, [
        ...conflicts.map((row) =>
            identityIngestionRejection({
                observedAt: row.observedAt,
                subject: `${row.masterKey}#${row.seq}`,
                reason: IdentityIngestionEventReason.manifestConflict,
            }),
        ),
        ...supersededClaimEvents,
    ]);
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
async function quarantine(db: Db, events: readonly CollectorEvent[]): Promise<void> {
    if (events.length === 0) return;
    await recordCollectorEvents(db, events);
}

/**
 * Pre-read the persisted blobless manifest claims (null hex) that verified evidence in this batch
 * could displace. The inArray bounds form a cartesian superset of the wanted (master_key, seq) pairs,
 * so the exact keys are filtered in TS, the same superset-then-filter shape as
 * rejectConflictingValidatorStatusRows. Observability input only: it never gates the write.
 */
async function loadSupersedableManifestClaims(
    db: Db,
    verifiedRows: readonly ManifestInsert[],
): Promise<PersistedManifestClaim[]> {
    if (verifiedRows.length === 0) return [];
    const masterKeys = [...new Set(verifiedRows.map((row) => row.masterKey))];
    const seqs = [...new Set(verifiedRows.map((row) => row.seq))];
    const wantedKeys = new Set(verifiedRows.map((row) => manifestRowKey(row.masterKey, row.seq)));
    const rows = await db
        .select({
            masterKey: manifest.masterKey,
            seq: manifest.seq,
            signingKey: manifest.signingKey,
            domain: manifest.domain,
            revoked: manifest.revoked,
            observedAt: manifest.observedAt,
        })
        .from(manifest)
        .where(and(inArray(manifest.masterKey, masterKeys), inArray(manifest.seq, seqs), isNull(manifest.manifestHex)));
    return rows.filter((row) => wantedKeys.has(manifestRowKey(row.masterKey, row.seq)));
}

// Private row builders and merge rules
//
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

/**
 * Does a persisted blobless claim's identity diverge from the verified evidence about to overwrite it?
 * Mirrors the `is distinct from` divergence guard on observed_at in the appendManifests upsert (null
 * normalized for signing_key and domain, revoked compared strictly), so a matching-field replay (the
 * blob just coalescing in) reads as no divergence and leaves the displaced sighting unquarantined.
 */
function manifestClaimDiverges(claim: PersistedManifestClaim, verified: ManifestInsert): boolean {
    return (
        (claim.signingKey ?? null) !== (verified.signingKey ?? null) ||
        (claim.domain ?? null) !== (verified.domain ?? null) ||
        claim.revoked !== verified.revoked
    );
}
