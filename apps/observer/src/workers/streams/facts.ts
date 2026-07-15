import type { LedgerIndex, NodePublicKey } from '@vhs-plus/domain';
import type { Fact } from '@vhs-plus/facts';
import type { XrplStreamMessage } from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import type { ValidationDeduper } from './deduper.ts';
import type { ManifestBackfill, SigningKeyResolver } from './identity.ts';
import { manifestToFacts } from './facts/manifest.ts';
import { validationToFacts } from './facts/validation.ts';
import type { ValidationVerifier } from './facts/validation-admission.ts';

export { streamLedgerMessageToClose, type LedgerMessageToCloseResult } from './facts/ledger-close.ts';
export type { ValidationVerifier } from './facts/validation-admission.ts';

type FactStreamMessage = Exclude<XrplStreamMessage, { readonly type: 'ledger' }>;

/** Convert one parsed stream message into writer facts. Rejections produce collector diagnostics. */
export function streamMessageToFacts(args: {
    readonly message: FactStreamMessage;
    // The reporting connection. Only validation conversion uses it, to attribute the pre-quorum drop
    // diagnostic that replaces the gated validation fact to its source.
    readonly node: NodePublicKey;
    readonly arrivalTime: Date;
    readonly deduper: ValidationDeduper;
    readonly logger: Logger;
    readonly logRejection?: (rejection: {
        readonly streamType: string;
        readonly reason: string;
        readonly message: string;
    }) => void;
    // null is a real runtime state (no configured network filter), not an absent argument.
    readonly expectedNetworkId: number | null;
    // null before the first quorum forms. Every production caller passes the current agreed index.
    readonly agreedLedgerIndex: LedgerIndex | null;
    readonly validationMaxLedgerLag: number;
    readonly signingKeys: SigningKeyResolver;
    readonly manifestBackfill: ManifestBackfill;
    // Optional verifier override for tests. Undefined in production, where the converter uses real crypto.
    readonly verifyValidation?: ValidationVerifier | undefined;
}): readonly Fact[] {
    switch (args.message.type) {
        case 'validation':
            return validationToFacts(args.message.raw, args);
        case 'manifest':
            return manifestToFacts(args.message.raw, args);
    }
}
