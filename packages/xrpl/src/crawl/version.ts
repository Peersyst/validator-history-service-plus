/**
 * Normalize an XRPL software version string by stripping a leading software-name prefix such as
 * `rippled-` or `xrpld-`, keeping the version number and any release suffix (e.g. `-rc1`, `-b1`).
 * `/crawl` reports `build_version` and peer `version` either bare (`3.2.0`) or name-prefixed
 * (`rippled-3.1.3`), so this collapses both forms onto the version number. Returns null for a
 * missing or empty value. A value with no recognizable `name-<number>` prefix is returned unchanged.
 */
export function normalizeVersion(raw: string | null | undefined): string | null {
    if (raw == null) {
        return null;
    }
    const trimmed = raw.trim();
    if (trimmed === '') {
        return null;
    }
    // Strip a leading "<name>-" prefix only when a version number follows, so a bare version or a
    // release suffix (which comes after the number, e.g. -rc1) is preserved untouched.
    const match = /^[A-Za-z][A-Za-z0-9]*-(\d.*)$/.exec(trimmed);
    return match?.[1] ?? trimmed;
}
