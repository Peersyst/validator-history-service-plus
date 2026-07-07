import { defaultNormalizeKey, type NormalizeKey } from '@vhs-plus/xrpl';
import type { ScheduledTask } from '../../runtime/scheduler.ts';
import { runCrawl, type RunCrawlDeps } from './run.ts';

/**
 * `createCrawlTask` is the scheduler adapter around `runCrawl`. Most deps are shared with the
 * runner, but `normalizeKey` and `now` are omitted and re-declared as optional so this adapter can
 * supply production defaults while `runCrawl` still receives fully resolved deps.
 */
export interface CrawlTaskDeps extends Omit<RunCrawlDeps, 'normalizeKey' | 'now'> {
    readonly intervalMs: number;
    readonly normalizeKey?: NormalizeKey; // defaults to the codec-validated normalizer
    readonly now?: () => Date;
}

/**
 * Build the scheduled crawl task. Runtime config owns seed mandatoriness (see parseCrawlSeeds); this
 * guard is a programmer-error backstop for direct callers, so it stays free of env-var vocabulary.
 */
export function createCrawlTask(deps: CrawlTaskDeps): ScheduledTask {
    if (deps.seeds.length === 0) {
        throw new Error('crawl task requires at least one seed');
    }
    const { intervalMs, normalizeKey: configuredNormalizeKey, now: configuredNow, ...runDeps } = deps;
    const now = configuredNow ?? (() => new Date());
    const normalizeKey = configuredNormalizeKey ?? defaultNormalizeKey;

    return {
        name: 'crawler',
        intervalMs,
        runOnStart: true,
        run: (ctx) => runCrawl({ ...runDeps, normalizeKey, now }, ctx),
    };
}
