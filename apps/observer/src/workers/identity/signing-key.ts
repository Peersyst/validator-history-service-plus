import {
    compareManifestCandidates,
    manifestSequenceToNumber,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    Result,
    validatorMasterPublicKeyToString,
    validatorSigningPublicKeyToString,
    type ManifestCandidateEvidence,
    type VerifiedManifestObservation,
    type ValidatorMasterPublicKey,
    type ValidatorSigningPublicKey,
} from '@vhs-plus/domain';

export interface SigningKeyResolverSnapshotRow {
    readonly signingKey: string | null;
    readonly masterKey: string;
    readonly seq: number;
    // The rest of the persisted winner's evidence, required so an equal-sequence live conflict is
    // arbitrated with the same comparator persistence used. The boot snapshot always reads verified rows
    // and carries the full evidence, so no field may default: a missing manifest hex would downgrade a
    // persisted verified winner to a claim and let a live blobless claim displace it.
    readonly domain: string | null;
    readonly revoked: boolean;
    readonly manifestHex: string | null;
}

interface LatestManifestState {
    readonly seq: number;
    // The winning candidate's evidence, retained so a same-sequence conflict is arbitrated by the same
    // comparator persistence uses rather than by arrival order.
    readonly candidate: ManifestCandidateEvidence;
}

/** In-memory signing-key to master-key resolver warmed from persisted manifests and UNL snapshots. */
export class SigningKeyResolverCache {
    // Only the master a signing key resolves to is read downstream. The seq lives in the
    // latestByMasterKey fence below, which is what orders replays and rotations.
    private readonly bySigningKey = new Map<string, ValidatorMasterPublicKey>();
    private readonly latestByMasterKey = new Map<string, LatestManifestState>();

    /**
     * Warms the resolver from a persisted snapshot. Rows whose master or signing key fail canonical
     * parsing cannot fence a seq and are skipped, then counted into the returned discard total. The
     * module stays logger-free, so the caller decides how to surface a non-zero discard count: a
     * corrupt historical row must be visible but must not boot-loop the process by throwing.
     */
    seed(rows: readonly SigningKeyResolverSnapshotRow[]): number {
        let discarded = 0;
        for (const row of rows) {
            const masterKey = parseValidatorMasterPublicKey(row.masterKey);
            if (Result.isError(masterKey)) {
                discarded += 1;
                continue;
            }
            if (row.signingKey === null) {
                // Revoked or signing-key-less masters still need a seq fence: without one, a
                // replayed older manifest for this master would see no existing entry and re-poison
                // attribution after a restart.
                this.applyLatest(masterKey.value, row.seq, snapshotCandidate(row, null));
                continue;
            }
            const signingKey = parseValidatorSigningPublicKey(row.signingKey);
            if (Result.isError(signingKey)) {
                discarded += 1;
                continue;
            }
            this.applyLatest(masterKey.value, row.seq, snapshotCandidate(row, signingKey.value));
        }
        return discarded;
    }

    applyManifest(manifest: VerifiedManifestObservation): void {
        this.applyLatest(manifest.masterKey, manifestSequenceToNumber(manifest.seq), {
            signingKey: manifest.revoked ? null : manifest.signingKey,
            domain: manifest.domain,
            revoked: manifest.revoked,
            manifestHex: manifest.manifestHex,
        });
    }

    resolve(signingKey: ValidatorSigningPublicKey): { readonly masterKey: ValidatorMasterPublicKey } | null {
        const masterKey = this.bySigningKey.get(validatorSigningPublicKeyToString(signingKey));
        return masterKey === undefined ? null : { masterKey };
    }

    private applyLatest(masterKey: ValidatorMasterPublicKey, seq: number, candidate: ManifestCandidateEvidence): void {
        const masterKeyString = validatorMasterPublicKeyToString(masterKey);
        const nextSigningKey = candidate.signingKey;
        const existing = this.latestByMasterKey.get(masterKeyString);
        if (existing !== undefined && existing.seq > seq) {
            return;
        }
        if (existing !== undefined && existing.seq === seq) {
            // Same sequence: either a same-sequence conflict (validator equivocation) or a pure replay.
            // Arbitrate with the same canonical comparator persistence uses, so the in-memory winner
            // matches the durable one order-independently. A pure replay compares equal and keeps the
            // installed mapping: re-running the install below would let a replayed manifest for a
            // signing key's previous master re-map that key after it legitimately rotated. Only a strict
            // canonical winner displaces the current mapping.
            if (compareManifestCandidates(candidate, existing.candidate) >= 0) {
                return;
            }
        }

        if (existing !== undefined && existing.candidate.signingKey !== null) {
            const current = this.bySigningKey.get(existing.candidate.signingKey);
            if (current !== undefined && validatorMasterPublicKeyToString(current) === masterKeyString) {
                this.bySigningKey.delete(existing.candidate.signingKey);
            }
        }

        this.latestByMasterKey.set(masterKeyString, { seq, candidate });
        if (nextSigningKey === null || nextSigningKey === masterKeyString) {
            return;
        }
        this.bySigningKey.set(nextSigningKey, masterKey);
    }
}

/** Project a boot snapshot row to candidate evidence. The row carries complete verified evidence. */
function snapshotCandidate(
    row: SigningKeyResolverSnapshotRow,
    signingKey: ValidatorSigningPublicKey | null,
): ManifestCandidateEvidence {
    return {
        signingKey,
        domain: row.domain,
        revoked: row.revoked,
        manifestHex: row.manifestHex,
    };
}
