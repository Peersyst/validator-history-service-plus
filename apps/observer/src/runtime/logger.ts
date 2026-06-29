import pino from 'pino';

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

/**
 * The structured logging surface the app depends on. It hides pino so call sites stay decoupled
 * from the logging backend. Each method takes a fields object plus a message.
 */
export interface Logger {
    debug(fields: Record<string, unknown>, message: string): void;
    info(fields: Record<string, unknown>, message: string): void;
    warn(fields: Record<string, unknown>, message: string): void;
    error(fields: Record<string, unknown>, message: string): void;
}

/** Construct a {@link Logger} backed by pino at the given level, optionally tagged with a name. */
export function createLogger(opts: { level: LogLevel; name?: string }): Logger {
    return pino({ level: opts.level, ...(opts.name ? { name: opts.name } : {}) });
}
