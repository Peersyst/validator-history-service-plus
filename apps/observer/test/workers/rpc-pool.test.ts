import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import { collectPublicRpcResponses } from '../../src/workers/rpc-pool.ts';

describe('collectPublicRpcResponses', () => {
    it('collects every URL result by default', async () => {
        const calls: string[] = [];
        const fetch = async (args: {
            readonly url: string;
            readonly timeoutMs: number;
            readonly signal?: AbortSignal;
        }) => {
            calls.push(`${args.url}:${args.timeoutMs}:${args.signal instanceof AbortSignal}`);
            return args.url === 'https://one.example' ? Result.err(new Error('failed')) : Result.ok(args.url);
        };
        const signal = new AbortController().signal;

        const result = await collectPublicRpcResponses({
            urls: ['https://one.example', 'https://two.example'],
            timeoutMs: 2500,
            signal,
            fetch,
        });

        expect(result.kind).toBe('completed');
        expect(calls).toEqual(['https://one.example:2500:true', 'https://two.example:2500:true']);
        expect(result.attempts.map((attempt) => attempt.url)).toEqual(['https://one.example', 'https://two.example']);
        const [first, second] = result.attempts;
        if (first === undefined || second === undefined) {
            throw new Error('expected two attempts');
        }
        expect(Result.isError(first.result)).toBe(true);
        expect(Result.isError(second.result)).toBe(false);
    });

    it('stops after the first successful response when requested', async () => {
        const calls: string[] = [];
        const fetch = async (args: {
            readonly url: string;
            readonly timeoutMs: number;
            readonly signal?: AbortSignal;
        }) => {
            calls.push(args.url);
            return args.url === 'https://one.example' ? Result.err(new Error('failed')) : Result.ok(args.url);
        };

        const result = await collectPublicRpcResponses({
            urls: ['https://one.example', 'https://two.example', 'https://three.example'],
            timeoutMs: 2500,
            signal: new AbortController().signal,
            fetch,
            stopAfterFirstSuccess: true,
        });

        expect(result.kind).toBe('completed');
        expect(calls).toEqual(['https://one.example', 'https://two.example']);
        expect(result.attempts.map((attempt) => attempt.url)).toEqual(['https://one.example', 'https://two.example']);
    });

    it('returns aborted without starting another URL when the caller signal aborts', async () => {
        const controller = new AbortController();
        const calls: string[] = [];
        const fetch = async (args: {
            readonly url: string;
            readonly timeoutMs: number;
            readonly signal?: AbortSignal;
        }) => {
            calls.push(args.url);
            controller.abort();
            return Result.err(new Error('failed'));
        };

        const result = await collectPublicRpcResponses({
            urls: ['https://one.example', 'https://two.example'],
            timeoutMs: 2500,
            signal: controller.signal,
            fetch,
        });

        expect(result).toEqual({ kind: 'aborted', attempts: [] });
        expect(calls).toEqual(['https://one.example']);
    });
});
