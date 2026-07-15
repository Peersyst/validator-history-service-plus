import pino from 'pino';

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

/**
 * The structured logging surface the app depends on. It hides pino so call sites stay decoupled
 * from the logging backend. Each method takes a fields object plus a message.
 */
export interface LogFields {
    readonly module: string;
    readonly data?: Record<string, unknown>;
}

export interface ErrorLogFields extends LogFields {
    readonly err?: unknown;
}

export interface Logger {
    debug(fields: LogFields, message: string): void;
    info(fields: LogFields, message: string): void;
    warn(fields: ErrorLogFields, message: string): void;
    error(fields: ErrorLogFields, message: string): void;
}

/** Construct a {@link Logger} backed by pino at the given level, optionally tagged with a name. */
export function createLogger(opts: { level: LogLevel; name?: string }): Logger {
    return pino({ level: opts.level, ...(opts.name ? { name: opts.name } : {}) });
}
