import { describe, expect, it } from '@jest/globals';
import {
    crawlRunIdToNumber,
    InvalidCrawlRunIdError,
    parseCrawlRunId,
    Result,
    type InvalidCrawlRunIdReason,
} from '../src/index.ts';

function expectInvalidCrawlRunId(input: unknown, reason: InvalidCrawlRunIdReason): void {
    const result = parseCrawlRunId(input);
    if (!Result.isError(result)) {
        throw new Error('expected crawl run id parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidCrawlRunIdError);
    expect(result.error).toMatchObject({ _tag: 'InvalidCrawlRunId', reason });
}

describe('parseCrawlRunId', () => {
    it('accepts positive safe integers', () => {
        const result = parseCrawlRunId(42);
        if (Result.isError(result)) {
            throw result.error;
        }

        expect(crawlRunIdToNumber(result.value)).toBe(42);
    });

    it('rejects invalid crawl run ids with stable reasons', () => {
        expectInvalidCrawlRunId('42', 'not_number');
        expectInvalidCrawlRunId(1.5, 'not_integer');
        expectInvalidCrawlRunId(Number.MAX_SAFE_INTEGER + 1, 'not_safe_integer');
        expectInvalidCrawlRunId(0, 'not_positive');
    });
});
