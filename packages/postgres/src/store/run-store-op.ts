import { Result } from '@vhs-plus/domain';
import { PostgresOperationFailedError, type ObserverStoreError } from '../errors.ts';

/**
 * Run one repository call behind a store facade, translating a thrown error into a
 * {@link PostgresOperationFailedError} tagged with the operation name. Facade methods whose
 * repository already returns a Result, or that must map their own typed errors first, keep their own
 * try/catch instead of routing through this.
 */
export async function runStoreOp<T>(operation: string, run: () => Promise<T>): Promise<Result<T, ObserverStoreError>> {
    try {
        return Result.ok(await run());
    } catch (cause: unknown) {
        return Result.err(new PostgresOperationFailedError({ operation, cause }));
    }
}
