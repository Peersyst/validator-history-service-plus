import { describe, expect, it } from '@jest/globals';
import {
    InvalidNodeConnectionSessionIdError,
    nodeConnectionSessionIdToNumber,
    parseNodeConnectionSessionId,
    Result,
    type InvalidNodeConnectionSessionIdReason,
} from '../src/index.ts';

function expectInvalidNodeConnectionSessionId(input: unknown, reason: InvalidNodeConnectionSessionIdReason): void {
    const result = parseNodeConnectionSessionId(input);
    if (!Result.isError(result)) {
        throw new Error('expected node connection session id parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidNodeConnectionSessionIdError);
    expect(result.error).toMatchObject({ _tag: 'InvalidNodeConnectionSessionId', reason });
}

describe('parseNodeConnectionSessionId', () => {
    it('accepts positive safe integers', () => {
        const result = parseNodeConnectionSessionId(42);
        if (Result.isError(result)) {
            throw result.error;
        }

        expect(nodeConnectionSessionIdToNumber(result.value)).toBe(42);
    });

    it('rejects invalid node connection session ids with stable reasons', () => {
        expectInvalidNodeConnectionSessionId('42', 'not_number');
        expectInvalidNodeConnectionSessionId(1.5, 'not_integer');
        expectInvalidNodeConnectionSessionId(Number.MAX_SAFE_INTEGER + 1, 'not_safe_integer');
        expectInvalidNodeConnectionSessionId(0, 'not_positive');
    });
});
