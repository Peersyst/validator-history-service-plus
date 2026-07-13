import { Result } from '@vhs-plus/domain';
import { asRecord } from '../value-parsers.ts';

/**
 * Rippled JSON-RPC envelope: a malformed `result` is *_rpc_invalid, a present `result.error` means
 * rippled answered and refused, which is *_rpc_failed. Callers supply their own error family through
 * the `invalid` and `failed` callbacks and start parsing at their actual content.
 */
export function unwrapRpcResult<E>(
    root: Record<string, unknown>,
    opts: {
        readonly label: string;
        readonly invalid: (message: string) => E;
        readonly failed: (message: string) => E;
    },
): Result<Record<string, unknown>, E> {
    const result = asRecord(root.result);
    if (result === null) {
        return Result.err(opts.invalid(`${opts.label} RPC result must be an object`));
    }
    if (result.error !== undefined) {
        return Result.err(opts.failed(`${opts.label} RPC returned ${String(result.error)}`));
    }
    return Result.ok(result);
}
