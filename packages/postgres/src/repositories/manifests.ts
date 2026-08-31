import {
    compareManifestCandidates,
    manifestSequenceToNumber,
    nodePublicKeyToString,
    parseValidatorSigningPublicKey,
    validatorMasterPublicKeyToString,
    validatorSigningPublicKeyToString,
    type ManifestCandidateEvidence,
    type ManifestObservation,
    type ValidatorSigningPublicKey,
} from '@vhs-plus/domain';
import { IdentityIngestionEventReason, identityIngestionRejection, type ManifestFactPayload } from '@vhs-plus/facts';
import { and, desc, inArray, isNotNull, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { manifest, manifestFirstRelay } from '../schema/index.ts';
import { insertNodeIdentities, toNodeAnchors, type NodeInsert } from './node-identities.ts';
import { recordCollectorEvents } from './ops.ts';
import { unwrapOrThrow } from './unwrap.ts';
import { insertValidatorIdentities, toValidatorAnchors, type ValidatorInsert } from './validators.ts';

// Row and operation types
//
export type ManifestInsert = typeof manifest.$inferInsert;
export type ManifestFirstRelayInsert = typeof manifestFirstRelay.$inferInsert;

export interface ReconcileManifestsResult {
    readonly accepted: readonly ManifestInsert[];
    readonly conflicted: readonly ManifestInsert[];
}

export interface SigningKeyResolverSnapshotRow {
    readonly signingKey: string | null;
    readonly masterKey: string;
    readonly seq: number;
    // The rest of the persisted candidate evidence, so a warmed cache can arbitrate a later
    // equal-sequence conflict with the same comparator this repository's fold uses.
    readonly domain: string | null;
    readonly revoked: boolean;
    readonly manifestHex: string;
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

/** Persistence projection: reporting stream nodes implied by attributed manifest facts. */
export function toManifestReportingNodeAnchors(facts: readonly ManifestFactPayload[]): NodeInsert[] {
    return toNodeAnchors(
        facts.flatMap((fact) =>
            fact.reportingNodePublicKey === null
                ? []
                : [{ nodePublicKey: fact.reportingNodePublicKey, observedAt: fact.manifest.observedAt }],
        ),
    );
}

/** Persistence projection: one candidate first-relay row per stream-attributed manifest fact. */
export function toManifestFirstRelayRows(facts: readonly ManifestFactPayload[]): ManifestFirstRelayInsert[] {
    return facts.flatMap((fact) =>
        fact.reportingNodePublicKey === null
            ? []
            : [
                  {
                      masterKey: validatorMasterPublicKeyToString(fact.manifest.masterKey),
                      seq: manifestSequenceToNumber(fact.manifest.seq),
                      reportingNodePublicKey: nodePublicKeyToString(fact.reportingNodePublicKey),
                      firstObservedAt: fact.manifest.observedAt,
                  },
              ],
    );
}

// Primitive writes
//
/** Keep the earliest observer-visible stream relay per manifest identity key. */
export async function upsertManifestFirstRelays(db: Db, rows: ManifestFirstRelayInsert[]): Promise<void> {
    const folded = foldManifestFirstRelayRows(rows);
    if (folded.length === 0) return;
    await db
        .insert(manifestFirstRelay)
        .values(folded)
        .onConflictDoUpdate({
            target: [manifestFirstRelay.masterKey, manifestFirstRelay.seq],
            set: {
                reportingNodePublicKey: sql`excluded.reporting_node_public_key`,
                firstObservedAt: sql`excluded.first_observed_at`,
            },
            setWhere: sql`excluded.first_observed_at < ${manifestFirstRelay.firstObservedAt}`,
        });
}

// Write workflows and state transitions
//
/**
 * Reconcile manifest changelog rows. Conflicting evidence for a persisted `(master_key, seq)` must not
 * fail the batch: the writer retries a failed group forever, so one bad row would wedge manifest
 * persistence. In-batch candidates are folded first (a multi-row `ON CONFLICT DO UPDATE` with
 * duplicate arbiter keys is a PostgreSQL cardinality violation), then each folded candidate is merged
 * against the persisted row with the same canonical rule the fold uses, under a per-key advisory lock
 * that serializes repository writers. Acceptance is therefore order-independent across batches as well
 * as within one: the canonically-earlier candidate wins whether it arrives in the first flush or a
 * later one, so the durable winner matches the in-memory signing-key cache, which arbitrates the same
 * conflict with the same comparator and needs no acknowledgment channel from the write path. Verified
 * evidence (non-null manifest hex) outranks a blobless claim. A persisted candidate overwritten by a
 * canonically-earlier one is displaced: its sighting leaves as a manifest_conflict event, and because
 * the displaced row was never an input it changes neither side of the returned split. Every original
 * candidate is classified against the durable winner, so accepted and conflicted are input-order
 * independent.
 */
export async function reconcileManifests(db: Db, rows: ManifestInsert[]): Promise<ReconcileManifestsResult> {
    if (rows.length === 0) return { accepted: [], conflicted: [] };
    return db.transaction((tx) => applyManifests(tx, rows));
}

/**
 * Apply one batch of manifest observations without stream relay context: anchor validator identities,
 * then reconcile the changelog rows. Replay stays idempotent on the `(master_key, seq)` primary key,
 * and revocation manifests store `signing_key = null` with `revoked = true`.
 */
export async function recordManifestObservations(db: Db, observations: readonly ManifestObservation[]): Promise<void> {
    return recordManifestFacts(
        db,
        observations.map((manifestObservation) => ({ manifest: manifestObservation, reportingNodePublicKey: null })),
    );
}

/**
 * Apply queued manifest facts atomically: anchor validator and reporting-node identities, reconcile
 * canonical manifest history, then retain the first observer-visible stream relay per identity key.
 */
export async function recordManifestFacts(db: Db, facts: readonly ManifestFactPayload[]): Promise<void> {
    if (facts.length === 0) return;
    const observations = facts.map((fact) => fact.manifest);
    await db.transaction(async (tx) => {
        await insertValidatorIdentities(tx, toManifestValidatorAnchors(observations));
        await insertNodeIdentities(tx, toManifestReportingNodeAnchors(facts));
        await reconcileManifests(tx, observations.map(toManifestRow));
        await upsertManifestFirstRelays(tx, toManifestFirstRelayRows(facts));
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
            domain: manifest.domain,
            revoked: manifest.revoked,
            manifestHex: manifest.manifestHex,
        })
        .from(manifest)
        .where(isNotNull(manifest.manifestHex))
        .orderBy(manifest.masterKey, desc(manifest.seq));

    return latestByMaster.flatMap((row) =>
        row.manifestHex === null
            ? []
            : [
                  {
                      masterKey: row.masterKey,
                      signingKey: row.signingKey,
                      seq: row.seq,
                      domain: row.domain,
                      revoked: row.revoked,
                      manifestHex: row.manifestHex,
                  },
              ],
    );
}

// Private DB helpers
//
async function applyManifests(db: Db, rows: ManifestInsert[]): Promise<ReconcileManifestsResult> {
    const folded = foldManifestRows(rows);
    await lockManifestRows(db, folded);

    // Read the persisted rows under the per-key locks, before deciding. The lock serializes repository
    // writers, so this snapshot is the authoritative prior state for each contended key, including a
    // claim another writer committed just before we took the lock.
    const existingRows = await loadManifestRows(db, folded);
    const existingByKey = new Map(existingRows.map((row) => [manifestRowKey(row.masterKey, row.seq), row]));

    // Decide the durable winner per key with the same merge the in-batch fold applies, so a persisted
    // candidate that loses to a canonically-earlier one is overwritten and its displaced sighting is
    // recorded as a conflict. The winner still drives accepted/conflicted classification for every key,
    // but only keys whose winner actually differs from the persisted row are written: a losing conflict
    // that keeps the persisted row and an exact replay both stay out of the upsert, so no tuple update
    // is issued for a no-op. Because the write rows are already merged, the upsert overwrites
    // unconditionally under the held locks. No on-conflict predicate is needed as the persistence gate.
    const writeRows: ManifestInsert[] = [];
    const finalByKey = new Map<string, ManifestInsert>();
    const displacedRows: ManifestInsert[] = [];
    for (const candidate of folded) {
        const key = manifestRowKey(candidate.masterKey, candidate.seq);
        const existing = existingByKey.get(key);
        const winner = existing === undefined ? candidate : mergeManifestRow(existing, candidate);
        finalByKey.set(key, winner);
        if (existing === undefined || manifestRowChanged(existing, winner)) {
            writeRows.push(winner);
        }
        if (existing !== undefined && manifestIdentityDiverges(existing, winner)) {
            displacedRows.push(existing);
        }
    }

    if (writeRows.length > 0) {
        await db
            .insert(manifest)
            .values(writeRows)
            .onConflictDoUpdate({
                target: [manifest.masterKey, manifest.seq],
                set: {
                    signingKey: sql`excluded.signing_key`,
                    domain: sql`excluded.domain`,
                    revoked: sql`excluded.revoked`,
                    manifestHex: sql`excluded.manifest_hex`,
                    observedAt: sql`excluded.observed_at`,
                },
            });
    }

    const accepted = rows.filter((row) => {
        const winner = finalByKey.get(manifestRowKey(row.masterKey, row.seq));
        return winner !== undefined && manifestRowsReplay(winner, row);
    });
    const acceptedRows = new Set(accepted);
    const conflicted = rows.filter((row) => !acceptedRows.has(row));

    // One original sighting can surface as a conflict from two directions in the same batch: a
    // rejected input row and the persisted row a canonically-earlier candidate displaced. When an
    // exact replay of the persisted row rides in a batch that also carries a winning earlier
    // candidate, the replayed input lands in `conflicted` and the identical persisted row is
    // displaced, so both point at the same evidence. Deduplicate the combined conflict sightings on
    // full evidence (master, seq, observedAt, signing key, domain, revoked, manifest hex) so that one
    // sighting yields one event, while a distinct conflicting candidate or a distinct observation time
    // still records its own. The returned accepted/conflicted split is untouched: it classifies every
    // original input, and only the recorded event set is collapsed.
    const conflictSightings = dedupeManifestConflictSightings([...conflicted, ...displacedRows]);
    await recordCollectorEvents(
        db,
        conflictSightings.map((row) =>
            identityIngestionRejection({
                observedAt: row.observedAt,
                subject: `${row.masterKey}#${row.seq}`,
                reason: IdentityIngestionEventReason.manifestConflict,
            }),
        ),
    );
    return { accepted, conflicted };
}

async function lockManifestRows(db: Db, rows: readonly ManifestInsert[]): Promise<void> {
    if (rows.length === 0) return;
    const ordered = [...rows].sort((left, right) =>
        manifestRowKey(left.masterKey, left.seq).localeCompare(manifestRowKey(right.masterKey, right.seq)),
    );
    const lockRows = sql.join(
        ordered.map((row, order) => sql`(${row.masterKey}::text, ${row.seq}::bigint, ${order}::integer)`),
        sql`, `,
    );
    await db.execute(sql`
        select pg_advisory_xact_lock(hashtextextended(lock_row.master_key, lock_row.seq))
        from (values ${lockRows}) as lock_row(master_key, seq, lock_order)
        order by lock_row.lock_order
    `);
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
/** Fold the earliest relay per `(masterKey, seq)`, preserving callback order for millisecond ties. */
function foldManifestFirstRelayRows(rows: readonly ManifestFirstRelayInsert[]): ManifestFirstRelayInsert[] {
    const folded = new Map<string, ManifestFirstRelayInsert>();
    for (const row of rows) {
        const key = manifestRowKey(row.masterKey, row.seq);
        const existing = folded.get(key);
        if (existing === undefined || row.firstObservedAt < existing.firstObservedAt) {
            folded.set(key, row);
        }
    }
    return Array.from(folded.values());
}

/**
 * Fold one candidate per `(masterKey, seq)` for the conflict-safe upsert. Each pair merges through
 * `mergeManifestRow`, the same rule the persisted-row merge uses, so an in-batch winner and a
 * cross-batch winner are decided identically. Classification happens only after the durable winner is
 * known, so arrival order cannot decide it.
 */
function foldManifestRows(rows: readonly ManifestInsert[]): ManifestInsert[] {
    const folded = new Map<string, ManifestInsert>();
    for (const row of rows) {
        const key = manifestRowKey(row.masterKey, row.seq);
        const existing = folded.get(key);
        folded.set(key, existing === undefined ? { ...row } : mergeManifestRow(existing, row));
    }
    return Array.from(folded.values());
}

/**
 * Merge an incoming candidate into an already-seen one for the same `(masterKey, seq)`. Replay-compatible
 * evidence keeps the existing identity, coalesces the verified blob in, and keeps the earliest sighting.
 * Otherwise the canonical comparator decides: a strictly earlier incoming candidate replaces the existing
 * one wholesale (carrying its own sighting), and any other incoming candidate loses. The same rule folds
 * in-batch duplicates and reconciles a folded candidate against the persisted row, so the durable winner
 * is order-independent both within a batch and across batches.
 */
function mergeManifestRow(existing: ManifestInsert, incoming: ManifestInsert): ManifestInsert {
    if (manifestRowsReplay(existing, incoming)) {
        return {
            ...existing,
            manifestHex: existing.manifestHex ?? incoming.manifestHex ?? null,
            observedAt: incoming.observedAt < existing.observedAt ? incoming.observedAt : existing.observedAt,
        };
    }
    if (compareManifestCandidates(toManifestCandidateEvidence(incoming), toManifestCandidateEvidence(existing)) < 0) {
        return { ...incoming };
    }
    return existing;
}

/**
 * Does the durable winner carry any change worth writing over the persisted row? Any difference in a
 * persisted column is a genuine change: verified-over-claim (manifest hex), canonical replacement,
 * revocation, domain or signing-key changes, and an earlier observedAt from replay coalescing. When the
 * winner is the persisted row itself (a losing conflict or an exact replay), every column matches and no
 * tuple update is issued.
 */
function manifestRowChanged(existing: ManifestInsert, winner: ManifestInsert): boolean {
    return (
        (existing.signingKey ?? null) !== (winner.signingKey ?? null) ||
        (existing.domain ?? null) !== (winner.domain ?? null) ||
        (existing.revoked ?? false) !== (winner.revoked ?? false) ||
        (existing.manifestHex ?? null) !== (winner.manifestHex ?? null) ||
        existing.observedAt.getTime() !== winner.observedAt.getTime()
    );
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

/** Persistence projection: normalize a changelog row to the shared canonical candidate evidence shape. */
function toManifestCandidateEvidence(row: ManifestInsert): ManifestCandidateEvidence {
    return {
        signingKey: parsePersistedSigningKey(row.signingKey ?? null),
        domain: row.domain ?? null,
        revoked: row.revoked ?? false,
        manifestHex: row.manifestHex ?? null,
    };
}

/**
 * Parse a persisted signing-key string into its branded domain value at the PostgreSQL boundary. Only a
 * persisted SQL null is revocation/no-key evidence, so it maps to a null key. Every non-null row is
 * written from an already-canonical key, so a canonical round-trip yields the same string and the
 * comparator stays deterministic. A non-null value that fails to parse is an impossible state the
 * observer itself wrote, so it throws rather than silently reinterpreting corrupted evidence as a
 * null-key revocation.
 */
function parsePersistedSigningKey(signingKey: string | null): ValidatorSigningPublicKey | null {
    if (signingKey === null) return null;
    return unwrapOrThrow(parseValidatorSigningPublicKey(signingKey));
}

function manifestRowKey(masterKey: string, seq: number): string {
    return `${masterKey}\0${seq}`;
}

/**
 * Collapse conflict sightings that describe the same observation before they become collector events.
 * Two entries dedupe only when master, seq, observed time, and the full candidate evidence match, so a
 * replayed input row and the identical persisted row it displaced yield one event, while a distinct
 * conflicting candidate or a distinct observation time keeps its own. First occurrence wins. Ordering of
 * the recorded events is otherwise irrelevant.
 */
function dedupeManifestConflictSightings(rows: readonly ManifestInsert[]): ManifestInsert[] {
    const byKey = new Map<string, ManifestInsert>();
    for (const row of rows) {
        const key = manifestConflictSightingKey(row);
        if (!byKey.has(key)) byKey.set(key, row);
    }
    return Array.from(byKey.values());
}

/**
 * Identity key for a conflict sighting. It spans master, seq, observed time, and every persisted
 * evidence column, so only genuinely identical sightings share a key. The columns are serialized as a
 * JSON tuple, so a null signing key, domain, or manifest hex stays distinct from an empty string (JSON
 * encodes `null` and `""` differently) and no field value can forge the delimiter between columns.
 */
function manifestConflictSightingKey(row: ManifestInsert): string {
    return JSON.stringify([
        row.masterKey,
        row.seq,
        row.observedAt.getTime(),
        row.signingKey ?? null,
        row.domain ?? null,
        row.revoked ?? false,
        row.manifestHex ?? null,
    ]);
}

/**
 * Did the durable winner overwrite the persisted row with different evidence? A matching-field merge
 * (the verified blob just coalescing into a compatible claim, or the earliest sighting winning) reads as
 * no divergence and leaves the persisted sighting without a conflict event. A canonical replacement
 * carries a different signing key, domain, or revocation state, so the displaced sighting leaves as one.
 * Two signature-verified blobs with otherwise identical evidence but different manifest hex are a
 * blob-only equivocation: the displaced verified sighting still leaves as a conflict, so canonical
 * replacement never silently erases it. Coalescing a blob into a blobless claim (existing hex null) is
 * not a conflict. Null is normalized for signing_key and domain, revoked compared strictly.
 */
function manifestIdentityDiverges(existing: ManifestInsert, winner: ManifestInsert): boolean {
    const existingHex = existing.manifestHex ?? null;
    const winnerHex = winner.manifestHex ?? null;
    const blobOnlyConflict = existingHex !== null && winnerHex !== null && existingHex !== winnerHex;
    return (
        (existing.signingKey ?? null) !== (winner.signingKey ?? null) ||
        (existing.domain ?? null) !== (winner.domain ?? null) ||
        (existing.revoked ?? false) !== (winner.revoked ?? false) ||
        blobOnlyConflict
    );
}
