import { Result, TaggedError } from 'better-result';
import { describeType, type Parsed } from './parse.ts';

/** Raw decimal XRPL server_version string from validation messages. */
export type XrplServerVersion = Parsed<string, 'XrplServerVersion'>;

export type InvalidXrplServerVersionReason = 'not_string' | 'empty' | 'not_decimal' | 'too_large';

const MAX_UINT64 = 18446744073709551615n;

const InvalidXrplServerVersionErrorBase = TaggedError('InvalidXrplServerVersion')<{
    message: string;
    reason: InvalidXrplServerVersionReason;
    actualType: string;
}>();

export class InvalidXrplServerVersionError extends InvalidXrplServerVersionErrorBase {
    constructor(args: { reason: InvalidXrplServerVersionReason; actualType: string }) {
        super({ message: 'XRPL server version must be a decimal uint64 string', ...args });
        this.name = 'InvalidXrplServerVersionError';
    }
}

/** Store the documented 64-bit server_version value as canonical decimal text. */
export function parseXrplServerVersion(input: unknown): Result<XrplServerVersion, InvalidXrplServerVersionError> {
    if (typeof input !== 'string') {
        return Result.err(new InvalidXrplServerVersionError({ reason: 'not_string', actualType: describeType(input) }));
    }
    if (input.length === 0) {
        return Result.err(new InvalidXrplServerVersionError({ reason: 'empty', actualType: describeType(input) }));
    }
    if (!/^\d+$/.test(input)) {
        return Result.err(
            new InvalidXrplServerVersionError({ reason: 'not_decimal', actualType: describeType(input) }),
        );
    }
    const value = BigInt(input);
    if (value > MAX_UINT64) {
        return Result.err(new InvalidXrplServerVersionError({ reason: 'too_large', actualType: describeType(input) }));
    }
    // Canonicalize (strips leading zeros) so equal versions never register as a change.
    return Result.ok(value.toString() as XrplServerVersion);
}

export function xrplServerVersionToString(version: XrplServerVersion): string {
    return version;
}
