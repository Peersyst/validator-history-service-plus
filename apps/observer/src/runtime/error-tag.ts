// Bounds arbitrary thrown values to a safe diagnostic tag: never raw message text,
// never an unbounded or unprintable string.
export function safeErrorTag(error: unknown): string {
    if (typeof error === 'object' && error !== null && '_tag' in error) {
        const tag = error._tag;
        if (typeof tag === 'string' && isSafeErrorTag(tag)) {
            return tag;
        }
    }
    if (error instanceof Error && isSafeErrorTag(error.name)) {
        return error.name;
    }
    return 'UnknownError';
}

function isSafeErrorTag(value: string): boolean {
    return /^[A-Za-z][A-Za-z0-9_-]{0,63}$/.test(value);
}
