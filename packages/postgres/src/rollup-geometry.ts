// Rollup grain. Fixed product decisions, never config: mixed-grain rows in one table would make
// history incomparable across time and deployments. Buckets are epoch-floored, which is identical to
// date_trunc over UTC hours and days while staying independent of the session timezone, and it lets a
// smoke test scale the whole clock down by editing these two values. Production values: 3600 and 86400.
export const HOUR_BUCKET_SECONDS = 3600;
export const DAY_BUCKET_SECONDS = 86400;
export const MILLIS_PER_HOUR = HOUR_BUCKET_SECONDS * 1000;
