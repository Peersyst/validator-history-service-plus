// The Ripple epoch (2000-01-01T00:00:00Z) offset from the Unix epoch, in seconds.
const RIPPLE_EPOCH_OFFSET_SECONDS = 946_684_800;

/** Convert Ripple epoch seconds from XRPL protocol fields to a UTC Date. */
export function rippleTimeToDate(seconds: number): Date {
    return new Date((seconds + RIPPLE_EPOCH_OFFSET_SECONDS) * 1000);
}
