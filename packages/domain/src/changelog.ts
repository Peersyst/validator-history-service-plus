/** A changelog row is appended on the first observed value or when the value changes. */
export function firstObservationOrChanged(prev: string | undefined, next: string): boolean {
    return prev === undefined || prev !== next;
}
