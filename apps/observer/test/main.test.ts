import { describe, expect, it } from '@jest/globals';
import { createObserverComposition } from '../src/main.ts';
import { loadConfig } from '../src/runtime/config.ts';
import { silentLogger } from './support/logger.ts';

describe('observer composition', () => {
    it('registers the production task set and preserves safe component shutdown order', () => {
        const config = loadConfig({
            CRAWL_SEEDS: 'seed.example.com',
            MANIFEST_RPC_URLS: 'https://rpc.example',
            LEDGER_BACKFILL_RPC_URLS: 'https://archive-1.example,https://archive-2.example',
        });

        const composition = createObserverComposition({
            config,
            logger: silentLogger,
            now: () => new Date('2026-01-01T00:00:00.000Z'),
            uptimeSeconds: () => 0,
        });

        expect(composition.scheduledTaskNames).toEqual([
            'heartbeat',
            'crawler',
            'unl-refresh',
            'negative-unl-refresh',
            'amendment-refresh',
            'validation-compaction',
            'probe-compaction',
            'retention',
            'stream-health',
            'geo-refresh',
        ]);
        expect(composition.componentNames).toEqual([
            'postgres',
            'writer',
            'xrpl-crawl-http',
            'manifest-backfill',
            'signing-key-cache-seed',
            'stream-supervisor',
            'probe-supervisor',
            'scheduler',
            'health-server',
        ]);
    });
});
