import { Result, TaggedError } from 'better-result';
import { describeType, type Parsed } from './parse.ts';

/** XRPL manifest revocation sequence value. */
export const MANIFEST_REVOCATION_SEQUENCE = 0xffffffff;

/** Non-negative safe-integer manifest sequence. */
export type ManifestSequence = Parsed<number, 'ManifestSequence'>;

/** Non-negative safe-integer validator-list sequence. */
export type UnlListSequence = Parsed<number, 'UnlListSequence'>;

export type InvalidSequenceReason = 'not_number' | 'not_integer' | 'not_safe_integer' | 'negative' | 'too_large';

const InvalidManifestSequenceErrorBase = TaggedError('InvalidManifestSequence')<{
    message: string;
    reason: InvalidSequenceReason;
    actualType: string;
}>();

export class InvalidManifestSequenceError extends InvalidManifestSequenceErrorBase {
    constructor(args: { reason: InvalidSequenceReason; actualType: string }) {
        super({ message: 'Manifest sequence must be an unsigned 32-bit integer', ...args });
        this.name = 'InvalidManifestSequenceError';
    }
}

const InvalidUnlListSequenceErrorBase = TaggedError('InvalidUnlListSequence')<{
    message: string;
    reason: InvalidSequenceReason;
    actualType: string;
}>();

export class InvalidUnlListSequenceError extends InvalidUnlListSequenceErrorBase {
    constructor(args: { reason: InvalidSequenceReason; actualType: string }) {
        super({ message: 'UNL list sequence must be an unsigned 32-bit integer', ...args });
        this.name = 'InvalidUnlListSequenceError';
    }
}

export function parseManifestSequence(input: unknown): Result<ManifestSequence, InvalidManifestSequenceError> {
    const error = invalidSequence(input, (args) => new InvalidManifestSequenceError(args));
    if (error !== null) {
        return Result.err(error);
    }
    return Result.ok(input as ManifestSequence);
}

export function parseUnlListSequence(input: unknown): Result<UnlListSequence, InvalidUnlListSequenceError> {
    const error = invalidSequence(input, (args) => new InvalidUnlListSequenceError(args));
    if (error !== null) {
        return Result.err(error);
    }
    return Result.ok(input as UnlListSequence);
}

export function manifestSequenceToNumber(sequence: ManifestSequence): number {
    return sequence;
}

export function unlListSequenceToNumber(sequence: UnlListSequence): number {
    return sequence;
}

function invalidSequence<E extends Error>(
    input: unknown,
    makeError: (args: { reason: InvalidSequenceReason; actualType: string }) => E,
): E | null {
    if (typeof input !== 'number') {
        return makeError({ reason: 'not_number', actualType: describeType(input) });
    }
    if (!Number.isInteger(input)) {
        return makeError({ reason: 'not_integer', actualType: describeType(input) });
    }
    if (!Number.isSafeInteger(input)) {
        return makeError({ reason: 'not_safe_integer', actualType: describeType(input) });
    }
    if (input < 0) {
        return makeError({ reason: 'negative', actualType: describeType(input) });
    }
    // Both manifest Sequence and validator-list sequence are UInt32 on the wire. JSON boundaries
    // (stream manifest messages, VL blobs) are not codec-bounded, so the bound is enforced here.
    if (input > MANIFEST_REVOCATION_SEQUENCE) {
        return makeError({ reason: 'too_large', actualType: describeType(input) });
    }
    return null;
}
