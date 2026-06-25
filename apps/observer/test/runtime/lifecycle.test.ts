import { describe, it, expect } from '@jest/globals';
import pino from 'pino';
import { Application, type Component } from '../../src/runtime/lifecycle.ts';

const silentLogger = (): pino.Logger => pino({ level: 'silent' });

function recordingComponent(name: string, log: string[], opts?: { failStart?: boolean }): Component {
    return {
        name,
        start: async () => {
            if (opts?.failStart) {
                throw new Error(`${name} start failed`);
            }
            log.push(`start:${name}`);
        },
        stop: async () => {
            log.push(`stop:${name}`);
        },
    };
}

describe('lifecycle', () => {
    it('starts in order and stops in reverse', async () => {
        const log: string[] = [];
        const app = new Application({
            logger: silentLogger(),
            components: [recordingComponent('a', log), recordingComponent('b', log)],
        });
        await app.start();
        await app.stop();
        expect(log).toEqual(['start:a', 'start:b', 'stop:b', 'stop:a']);
    });

    it('start failure stops already-started components and rethrows', async () => {
        const log: string[] = [];
        const app = new Application({
            logger: silentLogger(),
            components: [recordingComponent('a', log), recordingComponent('b', log, { failStart: true })],
        });
        await expect(app.start()).rejects.toThrow(/b start failed/);
        expect(log).toEqual(['start:a', 'stop:a']);
    });

    it('stop is idempotent', async () => {
        const log: string[] = [];
        const app = new Application({
            logger: silentLogger(),
            components: [recordingComponent('a', log)],
        });
        await app.start();
        await app.stop();
        await app.stop();
        expect(log).toEqual(['start:a', 'stop:a']);
    });
});
