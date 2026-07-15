import { Result, TaggedError } from 'better-result';
import { parseUppercaseHex, type Parsed } from './parse.ts';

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
    return Result.map(
        parseUppercaseHex(input, 64, (reason, actualType) => new InvalidAmendmentIdError({ reason, actualType })),
        (hex) => hex as AmendmentId,
    );
}

export function amendmentIdToString(amendmentId: AmendmentId): string {
    return amendmentId;
}
