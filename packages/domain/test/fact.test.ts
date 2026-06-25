import { describe, it, expect } from '@jest/globals';
import type { Fact, FactShape } from '../src/fact.ts';

describe('fact', () => {
    it('fact envelope is constructible and carries its fields', () => {
        const shape: FactShape = 'sample';
        const fact: Fact<{ value: number }> = {
            table: 'validation',
            shape,
            observedAt: new Date('2026-06-25T00:00:00.000Z'),
            payload: { value: 42 },
        };

        expect(fact.table).toBe('validation');
        expect(fact.shape).toBe('sample');
        expect(fact.observedAt.toISOString()).toBe('2026-06-25T00:00:00.000Z');
        expect(fact.payload.value).toBe(42);
    });

    it('changelog shape is a valid envelope shape', () => {
        const fact: Fact = {
            table: 'manifest',
            shape: 'changelog',
            observedAt: new Date(),
            payload: undefined,
        };

        expect(fact.shape).toBe('changelog');
    });
});
