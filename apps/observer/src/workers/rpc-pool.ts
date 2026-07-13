import { Result } from '@vhs-plus/domain';
import type { PublicRpcResponseAttempt } from '@vhs-plus/xrpl';
import type { Logger } from '../runtime/logger.ts';

// First success wins. lastInvalidUrl distinguishes "a server answered with an
// unusable body" from "nothing reachable" for the rejection event's reason.
export function firstSuccessfulAttempt<T, E extends { readonly reason: string }>(
    attempts: readonly PublicRpcResponseAttempt<T, E>[],
    opts: {
        readonly module: string;
        readonly invalidReason: string;
        readonly logger: Logger;
        readonly failMessage: string;
        // Extra per-worker warn fields, spread between url and reason so log lines keep their shape.
        readonly extraLogData?: Readonly<Record<string, unknown>>;
    },
): { readonly success: { readonly url: string; readonly value: T } | null; readonly lastInvalidUrl: string | null } {
    let lastInvalidUrl: string | null = null;
    for (const attempt of attempts) {
        if (!Result.isError(attempt.result)) {
            return { success: { url: attempt.url, value: attempt.result.value }, lastInvalidUrl };
        }
        if (attempt.result.error.reason === opts.invalidReason) {
            lastInvalidUrl = attempt.url;
        }
        opts.logger.warn(
            {
                module: opts.module,
                err: attempt.result.error,
                data: { url: attempt.url, ...opts.extraLogData, reason: attempt.result.error.reason },
            },
            opts.failMessage,
        );
    }
    return { success: null, lastInvalidUrl };
}
