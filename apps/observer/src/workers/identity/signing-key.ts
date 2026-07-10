import {
    manifestSequenceToNumber,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    Result,
    validatorMasterPublicKeyToString,
    validatorSigningPublicKeyToString,
    type VerifiedManifestObservation,
    type ValidatorMasterPublicKey,
    type ValidatorSigningPublicKey,
} from '@vhs-plus/domain';

export interface SigningKeyResolverSnapshotRow {
    readonly signingKey: string | null;
    readonly masterKey: string;
    readonly seq: number;
}

interface LatestManifestState {
    readonly signingKey: string | null;
    readonly seq: number;
}

/** In-memory signing-key to master-key resolver warmed from persisted manifests and UNL snapshots. */
export class SigningKeyResolverCache {
    // Only the master a signing key resolves to is read downstream; the seq lives in the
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
                this.applyLatest(masterKey.value, null, row.seq);
                continue;
            }
            const signingKey = parseValidatorSigningPublicKey(row.signingKey);
            if (Result.isError(signingKey)) {
                discarded += 1;
                continue;
            }
            this.applyLatest(masterKey.value, signingKey.value, row.seq);
        }
        return discarded;
    }

    applyManifest(manifest: VerifiedManifestObservation): void {
        this.applyLatest(
            manifest.masterKey,
            manifest.revoked ? null : manifest.signingKey,
            manifestSequenceToNumber(manifest.seq),
        );
    }

    resolve(signingKey: ValidatorSigningPublicKey): { readonly masterKey: ValidatorMasterPublicKey } | null {
        const masterKey = this.bySigningKey.get(validatorSigningPublicKeyToString(signingKey));
        return masterKey === undefined ? null : { masterKey };
    }

    private applyLatest(
        masterKey: ValidatorMasterPublicKey,
        signingKey: ValidatorSigningPublicKey | null,
        seq: number,
    ): void {
        const masterKeyString = validatorMasterPublicKeyToString(masterKey);
        const nextSigningKeyString = signingKey === null ? null : validatorSigningPublicKeyToString(signingKey);
        const existing = this.latestByMasterKey.get(masterKeyString);
        if (existing !== undefined && existing.seq > seq) {
            return;
        }
        if (existing !== undefined && existing.seq === seq) {
            // Same seq, either a same-seq conflict (different signing key, keep the first-installed
            // mapping) or a pure replay (identical signing key, already installed). Either way the
            // installed state must not change: re-running the set below on a pure replay would let a
            // replayed manifest for a signing key's previous master re-map that key back after it has
            // legitimately rotated to a new master.
            return;
        }

        if (existing !== undefined && existing.signingKey !== null) {
            const current = this.bySigningKey.get(existing.signingKey);
            if (current !== undefined && validatorMasterPublicKeyToString(current) === masterKeyString) {
                this.bySigningKey.delete(existing.signingKey);
            }
        }

        this.latestByMasterKey.set(masterKeyString, { signingKey: nextSigningKeyString, seq });
        if (nextSigningKeyString === null || nextSigningKeyString === masterKeyString) {
            return;
        }
        this.bySigningKey.set(nextSigningKeyString, masterKey);
    }
}
