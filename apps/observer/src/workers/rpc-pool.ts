import { Result } from '@vhs-plus/domain';
import type { PublicRpcEndpointFetch } from '@vhs-plus/xrpl';
import type { Logger } from '../runtime/logger.ts';
import { httpUrlLogOrigin } from '../runtime/url-log.ts';

/** One public RPC endpoint attempt and its typed result. */
export interface PublicRpcResponseAttempt<T, E> {
    readonly url: string;
    readonly result: Result<T, E>;
}

/** Result of traversing a configured public RPC endpoint pool. */
export type PublicRpcResponseCollection<T, E> =
    | { readonly kind: 'completed'; readonly attempts: readonly PublicRpcResponseAttempt<T, E>[] }
    | { readonly kind: 'aborted'; readonly attempts: readonly PublicRpcResponseAttempt<T, E>[] };

/**
 * Try configured public RPC URLs in order, stopping on shutdown or optionally after the first success.
 */
export async function collectPublicRpcResponses<T, E>(args: {
    readonly urls: readonly string[];
    readonly timeoutMs: number;
    readonly signal: AbortSignal;
    readonly fetch: PublicRpcEndpointFetch<T, E>;
    readonly stopAfterFirstSuccess?: boolean;
}): Promise<PublicRpcResponseCollection<T, E>> {
    const attempts: PublicRpcResponseAttempt<T, E>[] = [];
    for (const url of args.urls) {
        if (args.signal.aborted) {
            return { kind: 'aborted', attempts };
        }

        const result = await args.fetch({ url, timeoutMs: args.timeoutMs, signal: args.signal });
        if (args.signal.aborted) {
            return { kind: 'aborted', attempts };
        }

        attempts.push({ url, result });
        if (args.stopAfterFirstSuccess === true && !Result.isError(result)) {
            break;
        }
    }
    return { kind: 'completed', attempts };
}

// First success wins. lastInvalidUrl distinguishes "a server answered with an
// unusable body" from "nothing reachable" for the rejection event's reason.
export function firstSuccessfulAttempt<T, E extends { readonly reason: string }>(
    attempts: readonly PublicRpcResponseAttempt<T, E>[],
    opts: {
        readonly module: string;
        readonly invalidReason: string;
        readonly logger: Logger;
        readonly failMessage: string;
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
                data: {
                    endpoint: httpUrlLogOrigin(attempt.url),
                    ...opts.extraLogData,
                    reason: attempt.result.error.reason,
                },
            },
            opts.failMessage,
        );
    }
    return { success: null, lastInvalidUrl };
}
