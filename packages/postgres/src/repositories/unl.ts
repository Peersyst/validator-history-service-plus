import {
    Result,
    decideNegativeUnlTransitions,
    ledgerIndexToNumber,
    manifestSequenceToNumber,
    parseLedgerIndex,
    parseValidatorMasterPublicKey,
    publisherMasterPublicKeyToString,
    publisherSigningPublicKeyToString,
    unlListSequenceToNumber,
    validatorMasterPublicKeyToString,
    type LedgerIndex,
    type VerifiedManifestObservation,
    type NegativeUnlConflict,
    type NegativeUnlOpen,
    type NegativeUnlOpenInterval,
    type NegativeUnlSnapshotObservation,
    type UnlSnapshotObservation,
    type ValidatorMasterPublicKey,
} from '@vhs-plus/domain';
import { IdentityIngestionEventReason, identityIngestionRejection, type CollectorEvent } from '@vhs-plus/facts';
import { and, eq, isNull, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { PublisherManifestConflictError, UnlSequenceConflictError } from '../errors.ts';
import { negativeUnl, publisher, publisherManifest, unlList, unlListEntry } from '../schema/index.ts';
import { appendManifests, toManifestRow, type ManifestInsert } from './manifests.ts';
import { recordCollectorEvents } from './ops.ts';
import { insertValidatorIdentities, toValidatorAnchors } from './validators.ts';

// Row and operation types
//
export type PublisherInsert = typeof publisher.$inferInsert;
export type PublisherManifestInsert = typeof publisherManifest.$inferInsert;
export type UnlListInsert = typeof unlList.$inferInsert;
export type UnlListEntryInsert = typeof unlListEntry.$inferInsert;
export type NegativeUnlInsert = typeof negativeUnl.$inferInsert;

type UnlSnapshotEntry = UnlSnapshotObservation['entries'][number];

interface EmbeddedValidatorManifestRow {
    readonly entry: UnlSnapshotEntry;
    readonly manifest: VerifiedManifestObservation | null;
    readonly manifestRow: ManifestInsert | null;
}

// Primitive writes
//
export async function upsertPublishers(db: Db, rows: PublisherInsert[]): Promise<void> {
    const deduped = mergePublishers(rows);
    if (deduped.length === 0) return;
    await db
        .insert(publisher)
        .values(deduped)
        .onConflictDoUpdate({
            target: publisher.publisherId,
            set: {
                uri: sql`coalesce(excluded.uri, ${publisher.uri})`,
                name: sql`coalesce(excluded.name, ${publisher.name})`,
            },
        });
}

export async function appendPublisherManifests(db: Db, rows: PublisherManifestInsert[]): Promise<void> {
    const folded = foldPublisherManifestRows(rows);
    if (folded.length === 0) return;
    // Insert first, verify on conflict: a precheck SELECT before the insert is a race window in which
    // another writer of the same (publisher_id, seq) could slip in, letting a divergent manifest be
    // swallowed by onConflictDoNothing with no conflict signal. This mirrors the unl_list write in
    // recordPublisherUnlSnapshot: only the rows that did not insert are re-checked against the row that
    // actually won, so identical-evidence replay stays idempotent while divergence raises the conflict.
    const inserted = await db
        .insert(publisherManifest)
        .values(folded)
        .onConflictDoNothing()
        .returning({ publisherId: publisherManifest.publisherId, seq: publisherManifest.seq });
    const insertedKeys = new Set(inserted.map((row) => publisherManifestKey(row.publisherId, row.seq)));
    for (const row of folded) {
        if (!insertedKeys.has(publisherManifestKey(row.publisherId, row.seq))) {
            await assertPublisherManifestReplayOrNew(db, row);
        }
    }
}

// Write workflows and state transitions
//
/** Record one verified publisher UNL snapshot in one transaction. */
export async function recordPublisherUnlSnapshot(
    db: Db,
    snapshot: UnlSnapshotObservation,
): Promise<readonly VerifiedManifestObservation[]> {
    return db.transaction(async (tx) => {
        await upsertPublishers(tx, [toPublisherRow(snapshot)]);
        await appendPublisherManifests(tx, [toPublisherManifestRow(snapshot)]);

        await insertValidatorIdentities(
            tx,
            toValidatorAnchors(
                snapshot.entries.map((entry) => ({
                    validatorMasterKey: entry.validatorMasterKey,
                    observedAt: snapshot.acceptedAt,
                })),
            ),
        );
        const embeddedManifestRows = toEmbeddedValidatorManifestRows(snapshot);
        const manifestResult = await appendManifests(
            tx,
            embeddedManifestRows.flatMap((entry) => (entry.manifestRow === null ? [] : [entry.manifestRow])),
        );
        const acceptedManifestRows = new Set(manifestResult.accepted);
        const acceptedManifests = embeddedManifestRows.flatMap(({ manifest, manifestRow }) =>
            manifest !== null && manifestRow !== null && acceptedManifestRows.has(manifestRow) ? [manifest] : [],
        );
        // Insert first, verify on conflict: a precheck SELECT before the insert is a race window in
        // which another writer of the same (publisher_id, list_sequence) could slip in, letting this
        // snapshot's entries land under the other snapshot's list row.
        const listRow = toUnlListRow(snapshot);
        const inserted = await tx
            .insert(unlList)
            .values(listRow)
            .onConflictDoNothing()
            .returning({ listSequence: unlList.listSequence });
        if (inserted.length === 0) {
            await assertUnlListReplayOrNew(tx, listRow);
        }
        if (embeddedManifestRows.length > 0) {
            const entryRows = mergeUnlListEntries(
                embeddedManifestRows.map(({ entry, manifestRow }) =>
                    toUnlListEntryRow(snapshot, entry, manifestRow !== null && acceptedManifestRows.has(manifestRow)),
                ),
            );
            await tx.insert(unlListEntry).values(entryRows).onConflictDoNothing();
        }
        return acceptedManifests;
    });
}

// Restart replay is absorbed by the (validator_master_key, disabled_from_index) primary key.
// Chain semantics guarantee a genuine re-add carries a new FirstLedgerSequence, so a no-op here
// means the same open evidence was already persisted.
export async function openNegativeUnl(db: Db, rows: NegativeUnlInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db
        .insert(negativeUnl)
        .values(rows)
        .onConflictDoNothing({ target: [negativeUnl.validatorMasterKey, negativeUnl.disabledFromIndex] });
}

// Closes the validator's single open interval. The one-open rule makes from_index unnecessary.
export async function closeNegativeUnl(
    db: Db,
    args: Pick<NegativeUnlInsert, 'validatorMasterKey'> & { disabledToIndex: number; disabledToTime: Date | null },
): Promise<void> {
    const closed = await db
        .update(negativeUnl)
        .set({ disabledToIndex: args.disabledToIndex, disabledToTime: args.disabledToTime })
        .where(and(eq(negativeUnl.validatorMasterKey, args.validatorMasterKey), isNull(negativeUnl.disabledToIndex)))
        .returning({ validatorMasterKey: negativeUnl.validatorMasterKey });
    if (closed.length !== 1) {
        throw new Error(`No open NegativeUNL interval for validator ${args.validatorMasterKey}`);
    }
}

/** Record one pinned NegativeUNL read in one transaction: anchor, load, decide, close-then-open, record conflicts. */
export async function recordNegativeUnlSnapshot(db: Db, snapshot: NegativeUnlSnapshotObservation): Promise<void> {
    await db.transaction(async (tx) => {
        await insertValidatorIdentities(
            tx,
            toValidatorAnchors(
                snapshot.entries.map((entry) => ({
                    validatorMasterKey: entry.validatorMasterKey,
                    observedAt: snapshot.observedAt,
                })),
            ),
        );
        const open = await loadOpenNegativeUnl(tx);
        const decision = decideNegativeUnlTransitions(snapshot, open);
        // Close-before-open is load-bearing for gap re-entry: the same validator closes and reopens,
        // and negative_unl_one_open rejects a second open row until the old interval is closed.
        for (const close of decision.closes) {
            await closeNegativeUnl(tx, close);
        }
        await openNegativeUnl(tx, decision.opens.map(toNegativeUnlOpenRow));
        await recordCollectorEvents(
            tx,
            decision.conflicts.map((conflict) => negativeUnlConflictEvent(conflict, snapshot.observedAt)),
        );
    });
}

// Private DB helpers
//
async function loadOpenNegativeUnl(db: Db): Promise<readonly NegativeUnlOpenInterval[]> {
    const rows = await db
        .select({
            validatorMasterKey: negativeUnl.validatorMasterKey,
            disabledFromIndex: negativeUnl.disabledFromIndex,
        })
        .from(negativeUnl)
        .where(isNull(negativeUnl.disabledToIndex));
    return rows.map((row) => ({
        validatorMasterKey: parseValidatorMasterKeyOrThrow(row.validatorMasterKey),
        disabledFromIndex: parseLedgerIndexOrThrow(row.disabledFromIndex),
    }));
}

async function assertPublisherManifestReplayOrNew(db: Db, row: PublisherManifestInsert): Promise<void> {
    const existing = await db
        .select({
            signingKey: publisherManifest.signingKey,
            domain: publisherManifest.domain,
            revoked: publisherManifest.revoked,
            manifestHex: publisherManifest.manifestHex,
        })
        .from(publisherManifest)
        .where(and(eq(publisherManifest.publisherId, row.publisherId), eq(publisherManifest.seq, row.seq)))
        .limit(1);
    const current = existing[0];
    if (current === undefined) {
        return;
    }
    if (
        current.signingKey !== (row.signingKey ?? null) ||
        current.domain !== (row.domain ?? null) ||
        current.revoked !== (row.revoked ?? false) ||
        current.manifestHex !== row.manifestHex
    ) {
        throw new PublisherManifestConflictError({ publisherId: row.publisherId, seq: row.seq });
    }
}

async function assertUnlListReplayOrNew(db: Db, row: UnlListInsert): Promise<void> {
    const existing = await db
        .select({
            version: unlList.version,
            effectiveTime: unlList.effectiveTime,
            expirationTime: unlList.expirationTime,
            blobSha256: unlList.blobSha256,
            signature: unlList.signature,
            publisherManifestSeq: unlList.publisherManifestSeq,
        })
        .from(unlList)
        .where(and(eq(unlList.publisherId, row.publisherId), eq(unlList.listSequence, row.listSequence)))
        .limit(1);
    const current = existing[0];
    if (
        current !== undefined &&
        current.version === row.version &&
        current.effectiveTime?.getTime() === row.effectiveTime?.getTime() &&
        current.expirationTime.getTime() === row.expirationTime.getTime() &&
        current.blobSha256 === row.blobSha256 &&
        current.signature === row.signature &&
        current.publisherManifestSeq === row.publisherManifestSeq
    ) {
        return;
    }
    if (current === undefined) {
        const blobWinner = await db
            .select({ listSequence: unlList.listSequence })
            .from(unlList)
            .where(and(eq(unlList.publisherId, row.publisherId), eq(unlList.blobSha256, row.blobSha256)))
            .limit(1);
        if (blobWinner[0] === undefined) {
            throw new Error(`UNL list conflict winner disappeared for ${row.publisherId} sequence ${row.listSequence}`);
        }
    }
    throw new UnlSequenceConflictError({ publisherId: row.publisherId, listSequence: row.listSequence });
}

// Private row builders and merge rules
//
function toPublisherRow(snapshot: UnlSnapshotObservation): PublisherInsert {
    return {
        publisherId: publisherMasterPublicKeyToString(snapshot.publisherPublicKey),
        uri: snapshot.sourceUri,
        name: snapshot.publisherName,
    };
}

function toPublisherManifestRow(snapshot: UnlSnapshotObservation): PublisherManifestInsert {
    const manifest = snapshot.publisherManifest;
    return {
        publisherId: publisherMasterPublicKeyToString(snapshot.publisherPublicKey),
        seq: manifestSequenceToNumber(manifest.seq),
        observedAt: manifest.observedAt,
        signingKey: manifest.signingKey === null ? null : publisherSigningPublicKeyToString(manifest.signingKey),
        domain: manifest.domain,
        revoked: manifest.revoked,
        manifestHex: manifest.manifestHex,
    };
}

function toUnlListRow(snapshot: UnlSnapshotObservation): UnlListInsert {
    return {
        publisherId: publisherMasterPublicKeyToString(snapshot.publisherPublicKey),
        listSequence: unlListSequenceToNumber(snapshot.listSequence),
        version: snapshot.version,
        sourceUri: snapshot.sourceUri,
        effectiveTime: snapshot.effectiveTime,
        expirationTime: snapshot.expirationTime,
        acceptedAt: snapshot.acceptedAt,
        blob: snapshot.blob,
        blobSha256: snapshot.blobSha256,
        signature: snapshot.signature,
        publisherManifestSeq: manifestSequenceToNumber(snapshot.publisherManifest.seq),
    };
}

function toUnlListEntryRow(
    snapshot: UnlSnapshotObservation,
    entry: UnlSnapshotEntry,
    keepValidatorManifestLink: boolean,
): UnlListEntryInsert {
    return {
        publisherId: publisherMasterPublicKeyToString(snapshot.publisherPublicKey),
        listSequence: unlListSequenceToNumber(snapshot.listSequence),
        validatorMasterKey: validatorMasterPublicKeyToString(entry.validatorMasterKey),
        validatorManifestSeq:
            !keepValidatorManifestLink || entry.manifest === null ? null : manifestSequenceToNumber(entry.manifest.seq),
    };
}

function toNegativeUnlOpenRow(open: NegativeUnlOpen): NegativeUnlInsert {
    return {
        validatorMasterKey: validatorMasterPublicKeyToString(open.validatorMasterKey),
        disabledFromIndex: ledgerIndexToNumber(open.disabledFromIndex),
    };
}

// Boundary parsers: persisted open-interval strings and numbers become branded domain values before
// the fold sees them. An invalid persisted value is an impossible state the observer itself wrote, so
// it throws rather than silently degrading.
function parseValidatorMasterKeyOrThrow(value: string): ValidatorMasterPublicKey {
    const parsed = parseValidatorMasterPublicKey(value);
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

function negativeUnlConflictEvent(conflict: NegativeUnlConflict, observedAt: Date): CollectorEvent {
    return identityIngestionRejection({
        observedAt,
        subject: conflict.validatorMasterKey,
        reason: IdentityIngestionEventReason.negativeUnlConflict,
    });
}

function toEmbeddedValidatorManifestRows(snapshot: UnlSnapshotObservation): EmbeddedValidatorManifestRow[] {
    return snapshot.entries.map((entry) => {
        const manifest = entry.manifest === null ? null : toManifestObservation(snapshot, entry.manifest);
        return {
            entry,
            manifest,
            manifestRow: manifest === null ? null : toManifestRow(manifest),
        };
    });
}

function toManifestObservation(
    snapshot: UnlSnapshotObservation,
    manifest: NonNullable<UnlSnapshotObservation['entries'][number]['manifest']>,
): VerifiedManifestObservation {
    return { ...manifest, observedAt: snapshot.acceptedAt };
}

function publisherManifestKey(publisherId: string, seq: number): string {
    return `${publisherId} ${seq}`;
}

function foldPublisherManifestRows(rows: readonly PublisherManifestInsert[]): PublisherManifestInsert[] {
    const folded = new Map<string, PublisherManifestInsert>();
    for (const row of rows) {
        const key = publisherManifestKey(row.publisherId, row.seq);
        const existing = folded.get(key);
        if (existing === undefined) {
            folded.set(key, { ...row });
            continue;
        }
        if (!publisherManifestEvidenceMatches(existing, row)) {
            throw new PublisherManifestConflictError({ publisherId: row.publisherId, seq: row.seq });
        }
        if (row.observedAt < existing.observedAt) {
            folded.set(key, { ...row });
        }
    }
    return Array.from(folded.values());
}

function publisherManifestEvidenceMatches(left: PublisherManifestInsert, right: PublisherManifestInsert): boolean {
    return (
        (left.signingKey ?? null) === (right.signingKey ?? null) &&
        (left.domain ?? null) === (right.domain ?? null) &&
        (left.revoked ?? false) === (right.revoked ?? false) &&
        left.manifestHex === right.manifestHex
    );
}

function mergeUnlListEntries(rows: readonly UnlListEntryInsert[]): UnlListEntryInsert[] {
    const merged = new Map<string, UnlListEntryInsert>();
    for (const row of rows) {
        const key = `${row.publisherId}\0${row.listSequence}\0${row.validatorMasterKey}`;
        const existing = merged.get(key);
        if (existing === undefined || existing.validatorManifestSeq === null) {
            merged.set(key, { ...row });
            continue;
        }
        if (row.validatorManifestSeq !== null && row.validatorManifestSeq !== existing.validatorManifestSeq) {
            throw new Error(`Conflicting accepted manifest links for validator ${row.validatorMasterKey}`);
        }
    }
    return Array.from(merged.values());
}

function mergePublishers(rows: PublisherInsert[]): PublisherInsert[] {
    const merged = new Map<string, PublisherInsert>();
    for (const row of rows) {
        const existing = merged.get(row.publisherId);
        if (existing === undefined) {
            merged.set(row.publisherId, { ...row });
            continue;
        }
        if (row.uri != null) existing.uri = row.uri;
        if (row.name != null) existing.name = row.name;
    }
    return Array.from(merged.values());
}
