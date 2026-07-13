import { Result } from '@vhs-plus/domain';

// Persisted values were written by the observer itself, so an unparseable one is an
// impossible state: throw instead of degrading.
export function unwrapOrThrow<T>(result: Result<T, unknown>): T {
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}
