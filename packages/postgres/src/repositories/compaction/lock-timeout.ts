export function isLockTimeoutError(err: unknown): boolean {
    let cursor: unknown = err;
    while (cursor !== null && cursor !== undefined && typeof cursor === 'object') {
        if ((cursor as { code?: unknown }).code === '55P03') return true;
        cursor = (cursor as { cause?: unknown }).cause;
    }
    return false;
}
