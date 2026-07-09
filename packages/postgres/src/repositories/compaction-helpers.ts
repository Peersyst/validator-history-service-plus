export function isLockTimeoutError(err: unknown): boolean {
    let cursor: unknown = err;
    while (cursor != null && typeof cursor === 'object') {
        if ((cursor as { code?: unknown }).code === '55P03') return true;
        cursor = (cursor as { cause?: unknown }).cause;
    }
    return false;
}

export function distinctCount(rows: readonly unknown[], key: string): number {
    const seen = new Set<string>();
    for (const row of rows) {
        seen.add(String((row as Record<string, unknown>)[key]));
    }
    return seen.size;
}
