import { Result, TaggedError } from 'better-result';
import { describeType, type Parsed } from './parse.ts';

/** Canonical uppercase 64-character XRPL amendment id. */
export type AmendmentId = Parsed<string, 'AmendmentId'>;

export type InvalidAmendmentIdReason = 'not_string' | 'bad_length' | 'not_hex';

const InvalidAmendmentIdErrorBase = TaggedError('InvalidAmendmentId')<{
    message: string;
    reason: InvalidAmendmentIdReason;
    actualType: string;
}>();

export class InvalidAmendmentIdError extends InvalidAmendmentIdErrorBase {
    constructor(args: { reason: InvalidAmendmentIdReason; actualType: string }) {
        super({ message: 'Amendment id must be 64 uppercase hexadecimal characters', ...args });
        this.name = 'InvalidAmendmentIdError';
    }
}

/** Parse and normalize an XRPL amendment id to uppercase hex. */
export function parseAmendmentId(input: unknown): Result<AmendmentId, InvalidAmendmentIdError> {
    if (typeof input !== 'string') {
        return Result.err(new InvalidAmendmentIdError({ reason: 'not_string', actualType: describeType(input) }));
    }
    const normalized = input.toUpperCase();
    if (normalized.length !== 64) {
        return Result.err(new InvalidAmendmentIdError({ reason: 'bad_length', actualType: describeType(input) }));
    }
    if (!/^[0-9A-F]{64}$/.test(normalized)) {
        return Result.err(new InvalidAmendmentIdError({ reason: 'not_hex', actualType: describeType(input) }));
    }
    return Result.ok(normalized as AmendmentId);
}

export function amendmentIdToString(amendmentId: AmendmentId): string {
    return amendmentId;
}
