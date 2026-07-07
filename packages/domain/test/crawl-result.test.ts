import { describe, expect, it } from '@jest/globals';
import { isCrawlIncompleteResult } from '../src/index.ts';

describe('isCrawlIncompleteResult', () => {
    it('treats a successful crawl as complete', () => {
        expect(isCrawlIncompleteResult('success')).toBe(false);
    });

    it('treats non-success terminal outcomes as incomplete', () => {
        // Both branches that should emit a crawl_incomplete diagnostic.
        expect(isCrawlIncompleteResult('timeout')).toBe(true);
        expect(isCrawlIncompleteResult('error')).toBe(true);
    });
});
