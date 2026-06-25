export type FactShape = 'sample' | 'changelog';

export interface Fact<T = unknown> {
    table: string;
    shape: FactShape; // backpressure: drop oldest 'sample', never 'changelog'
    observedAt: Date;
    payload: T;
}
