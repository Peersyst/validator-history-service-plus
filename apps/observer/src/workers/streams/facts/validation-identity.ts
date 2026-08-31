import type { ValidatorMasterPublicKey } from '@vhs-plus/domain';
import { IdentityIngestionEventReason, makeStreamMessageRejectedEvent, queuedFact, type Fact } from '@vhs-plus/facts';
import type { RawValidationMessage } from '@vhs-plus/xrpl';
import { resolveValidatorMasterKey } from '../attribution.ts';
import type { ValidationDedupKey } from '../deduper.ts';
import { identityIngestionDiscarded, reject, VALIDATION_RECEIVED_STREAM_TYPE } from './diagnostics.ts';
import type { ValidationFactContext } from './validation.ts';
import { decodeValidationManifest } from './validation-manifest.ts';

export type ValidationIdentityDecision =
    | {
          readonly kind: 'accepted';
          readonly masterKey: ValidatorMasterPublicKey;
          readonly facts: readonly Fact[];
      }
    | { readonly kind: 'stop'; readonly facts: readonly Fact[] };

export function resolveValidationIdentity(
    raw: RawValidationMessage,
    dedupKey: ValidationDedupKey,
    ctx: ValidationFactContext,
): ValidationIdentityDecision {
    const cachedMasterKey = ctx.signingKeys.resolve(raw.validationPublicKey)?.masterKey ?? null;
    const validationManifest = decodeValidationManifest(raw, ctx, cachedMasterKey);
    const attribution = resolveValidatorMasterKey(raw, validationManifest, cachedMasterKey);
    if (attribution.kind !== 'accepted') {
        ctx.deduper.evict(dedupKey);
        const facts: Fact[] = [];
        if (validationManifest.kind === 'verified') {
            facts.push(
                queuedFact.manifest({
                    manifest: validationManifest.manifest,
                    reportingNodePublicKey: ctx.node,
                }),
            );
        } else if (validationManifest.kind === 'rejected') {
            facts.push(reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, validationManifest.reason));
        }
        if (attribution.kind === 'unresolved') {
            const attemptWindowOpened = ctx.manifestBackfill.enqueue(raw.validationPublicKey);
            if (attemptWindowOpened) {
                ctx.logger.debug(
                    {
                        module: 'streams',
                        data: { streamType: VALIDATION_RECEIVED_STREAM_TYPE, reason: 'unresolved_signing_key' },
                    },
                    'stream validation attribution pending manifest backfill',
                );
                facts.push(
                    makeStreamMessageRejectedEvent({
                        observedAt: ctx.arrivalTime,
                        streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                        reason: 'unresolved_signing_key',
                    }),
                );
            }
            return { kind: 'stop', facts };
        }
        facts.push(reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, attribution.reason));
        return { kind: 'stop', facts };
    }

    const facts: Fact[] = [];
    if (validationManifest.kind === 'verified') {
        facts.push(
            queuedFact.manifest({
                manifest: validationManifest.manifest,
                reportingNodePublicKey: ctx.node,
            }),
        );
    } else if (validationManifest.kind === 'rejected') {
        facts.push(reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, validationManifest.reason));
    }
    if (attribution.mismatch !== null) {
        facts.push(
            identityIngestionDiscarded(ctx, {
                streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                masterKey: attribution.mismatch.claimedMasterKey,
                reason: IdentityIngestionEventReason.signingKeyMasterMismatch,
                message: 'stream validation attribution mismatch',
            }),
        );
    }

    return { kind: 'accepted', masterKey: attribution.masterKey, facts };
}
