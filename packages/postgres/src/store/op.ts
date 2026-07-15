import { Result } from '@vhs-plus/domain';
import { PostgresOperationFailedError } from '../errors.ts';

/**
 * Run one repository call behind a store facade, translating a thrown error into a
 * {@link PostgresOperationFailedError} tagged with the operation name. This is the only error the
 * helper can produce, so it declares exactly that. Facade methods whose repository already returns a
 * Result, or that must map their own typed conflicts first, keep their own try/catch instead of
 * routing through this, and widen their return union to include those specific conflicts.
 */
export async function runOp<T>(
    operation: string,
    run: () => Promise<T>,
): Promise<Result<T, PostgresOperationFailedError>> {
    try {
        return Result.ok(await run());
    } catch (cause: unknown) {
        return Result.err(new PostgresOperationFailedError({ operation, cause }));
    }
}
