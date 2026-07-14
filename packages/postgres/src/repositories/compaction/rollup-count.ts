export function distinctCount(rows: readonly unknown[], key: string): number {
    const seen = new Set<string>();
    for (const row of rows) {
        seen.add(String((row as Record<string, unknown>)[key]));
    }
    return seen.size;
}
