// The Ripple epoch (2000-01-01T00:00:00Z) offset from the Unix epoch, in seconds.
const RIPPLE_EPOCH_OFFSET_SECONDS = 946_684_800;
const MAX_DATE_SECONDS = 8_640_000_000_000;

/** Largest non-negative Ripple timestamp that JavaScript Date can represent. */
export const MAX_RIPPLE_TIME_SECONDS = MAX_DATE_SECONDS - RIPPLE_EPOCH_OFFSET_SECONDS;

/** Convert Ripple epoch seconds from XRPL protocol fields to a UTC Date. */
export function rippleTimeToDate(seconds: number): Date {
    return new Date((seconds + RIPPLE_EPOCH_OFFSET_SECONDS) * 1000);
}
