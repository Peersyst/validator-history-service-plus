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
// supersede overwrites it, so the displaced identity's sighting can still be recorded as a conflict event.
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
        manifestHex: o.evidence === 'verified' ? o.manifestHex : null,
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
 * persistence. In-batch candidates are folded first (a multi-row `ON CONFLICT DO UPDATE` with
 * duplicate arbiter keys is a PostgreSQL cardinality violation), then the replay predicate rides the
 * conflict branch itself so a concurrent writer cannot slip conflicting evidence past a pre-check.
 * The persisted winner is loaded after the write and every original candidate is classified against
 * it, making accepted and conflicted results independent of input order. Verified evidence (non-null
 * manifest hex) can supersede a persisted blobless claim. That supersede records the displaced claim
 * as a manifest_conflict event carrying the claim's own sighting. Per-key transaction locks serialize
 * repository writers before the observability read, so a concurrently committed claim is included.
 * The conflict-branch predicate remains the persistence gate, and writtenKeys confirms the row was
 * actually taken. The displaced persisted claim was never an input row, so it changes neither side
 * of the returned split.
 */
export async function appendManifests(db: Db, rows: ManifestInsert[]): Promise<AppendManifestsResult> {
    if (rows.length === 0) return { accepted: [], conflicted: [] };
    return db.transaction((tx) => applyManifests(tx, rows));
}

async function applyManifests(db: Db, rows: ManifestInsert[]): Promise<AppendManifestsResult> {
    const folded = foldManifestRows(rows);
    await lockManifestRows(db, folded);
    const writtenKeys = new Set<string>();
    const supersededClaimEvents: CollectorEvent[] = [];

    // Snapshot the persisted blobless claims a verified supersede in this batch would silently
    // overwrite. This read is for observability only; the conflict branch remains the persistence gate.
    const verifiedRows = folded.filter((row) => (row.manifestHex ?? null) !== null);
    const supersedableClaims = await loadSupersedableManifestClaims(db, verifiedRows);
    const written = await db
        .insert(manifest)
        .values(folded)
        .onConflictDoUpdate({
            target: [manifest.masterKey, manifest.seq],
            // Verified beats unverified. Otherwise only replay-compatible evidence can update the row.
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

    const persistedRows = await loadManifestRows(db, folded);
    const persistedByKey = new Map(persistedRows.map((row) => [manifestRowKey(row.masterKey, row.seq), row]));
    const accepted = rows.filter((row) => {
        const persisted = persistedByKey.get(manifestRowKey(row.masterKey, row.seq));
        return persisted !== undefined && manifestRowsReplay(persisted, row);
    });
    const acceptedRows = new Set(accepted);
    const conflicted = rows.filter((row) => !acceptedRows.has(row));

    const verifiedByKey = new Map(verifiedRows.map((row) => [manifestRowKey(row.masterKey, row.seq), row]));
    for (const claim of supersedableClaims) {
        const key = manifestRowKey(claim.masterKey, claim.seq);
        const verified = verifiedByKey.get(key);
        if (verified === undefined || !writtenKeys.has(key) || !manifestClaimDiverges(claim, verified)) continue;
        supersededClaimEvents.push(
            identityIngestionRejection({
                observedAt: claim.observedAt,
                subject: `${claim.masterKey}#${claim.seq}`,
                reason: IdentityIngestionEventReason.manifestConflict,
            }),
        );
    }

    await recordCollectorEvents(db, [
        ...conflicted.map((row) =>
            identityIngestionRejection({
                observedAt: row.observedAt,
                subject: `${row.masterKey}#${row.seq}`,
                reason: IdentityIngestionEventReason.manifestConflict,
            }),
        ),
        ...supersededClaimEvents,
    ]);
    return { accepted, conflicted };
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
async function lockManifestRows(db: Db, rows: readonly ManifestInsert[]): Promise<void> {
    const ordered = [...rows].sort((left, right) =>
        manifestRowKey(left.masterKey, left.seq).localeCompare(manifestRowKey(right.masterKey, right.seq)),
    );
    for (const row of ordered) {
        await db.execute(sql`select pg_advisory_xact_lock(hashtextextended(${row.masterKey}, ${row.seq}))`);
    }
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

async function loadManifestRows(db: Db, candidates: readonly ManifestInsert[]): Promise<ManifestInsert[]> {
    const masterKeys = [...new Set(candidates.map((row) => row.masterKey))];
    const seqs = [...new Set(candidates.map((row) => row.seq))];
    const wantedKeys = new Set(candidates.map((row) => manifestRowKey(row.masterKey, row.seq)));
    const rows = await db
        .select()
        .from(manifest)
        .where(and(inArray(manifest.masterKey, masterKeys), inArray(manifest.seq, seqs)));
    return rows.filter((row) => wantedKeys.has(manifestRowKey(row.masterKey, row.seq)));
}

// Private row builders and merge rules
//
/**
 * Fold one candidate per `(masterKey, seq)` for the conflict-safe upsert. Replay-compatible rows merge,
 * verified evidence outranks claims, and otherwise a canonical evidence ordering picks the candidate.
 * Classification happens only after loading the persisted winner, so arrival order cannot decide it.
 */
function foldManifestRows(rows: readonly ManifestInsert[]): ManifestInsert[] {
    const folded = new Map<string, ManifestInsert>();
    for (const row of rows) {
        const key = manifestRowKey(row.masterKey, row.seq);
        const existing = folded.get(key);
        if (existing === undefined) {
            folded.set(key, { ...row });
            continue;
        }
        if (manifestRowsReplay(existing, row)) {
            folded.set(key, {
                ...existing,
                manifestHex: existing.manifestHex ?? row.manifestHex ?? null,
                observedAt: row.observedAt < existing.observedAt ? row.observedAt : existing.observedAt,
            });
            continue;
        }
        if (compareManifestCandidates(row, existing) < 0) {
            folded.set(key, { ...row });
        }
    }
    return Array.from(folded.values());
}

function manifestRowsReplay(left: ManifestInsert, right: ManifestInsert): boolean {
    const leftHex = left.manifestHex ?? null;
    const rightHex = right.manifestHex ?? null;
    return (
        (left.signingKey ?? null) === (right.signingKey ?? null) &&
        (left.domain ?? null) === (right.domain ?? null) &&
        (left.revoked ?? false) === (right.revoked ?? false) &&
        (leftHex === null || rightHex === null || leftHex === rightHex)
    );
}

function compareManifestCandidates(left: ManifestInsert, right: ManifestInsert): number {
    const leftVerified = (left.manifestHex ?? null) !== null;
    const rightVerified = (right.manifestHex ?? null) !== null;
    if (leftVerified !== rightVerified) {
        return leftVerified ? -1 : 1;
    }
    const leftEvidence = JSON.stringify([
        left.signingKey ?? null,
        left.domain ?? null,
        left.revoked ?? false,
        left.manifestHex ?? null,
    ]);
    const rightEvidence = JSON.stringify([
        right.signingKey ?? null,
        right.domain ?? null,
        right.revoked ?? false,
        right.manifestHex ?? null,
    ]);
    return leftEvidence < rightEvidence ? -1 : leftEvidence > rightEvidence ? 1 : 0;
}

function manifestRowKey(masterKey: string, seq: number): string {
    return `${masterKey}\0${seq}`;
}

/**
 * Does a persisted blobless claim's identity diverge from the verified evidence about to overwrite it?
 * Mirrors the `is distinct from` divergence guard on observed_at in the appendManifests upsert (null
 * normalized for signing_key and domain, revoked compared strictly), so a matching-field replay (the
 * blob just coalescing in) reads as no divergence and leaves the displaced sighting without a conflict event.
 */
function manifestClaimDiverges(claim: PersistedManifestClaim, verified: ManifestInsert): boolean {
    return (
        (claim.signingKey ?? null) !== (verified.signingKey ?? null) ||
        (claim.domain ?? null) !== (verified.domain ?? null) ||
        claim.revoked !== (verified.revoked ?? false)
    );
}
