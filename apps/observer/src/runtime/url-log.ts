/** Return a credential-free HTTP endpoint identifier suitable for structured logs. */
export function httpUrlLogOrigin(value: string): string {
    try {
        const url = new URL(value);
        if (url.protocol === 'http:' || url.protocol === 'https:') {
            return url.origin;
        }
    } catch {
        // Invalid configured URLs are reported without reflecting the unsafe input.
    }
    return 'invalid-http-url';
}
