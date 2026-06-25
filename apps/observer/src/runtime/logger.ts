import pino from 'pino';

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

export interface Logger {
    debug(fields: Record<string, unknown>, message: string): void;
    info(fields: Record<string, unknown>, message: string): void;
    warn(fields: Record<string, unknown>, message: string): void;
    error(fields: Record<string, unknown>, message: string): void;
}

export function createLogger(opts: { level: LogLevel; name?: string }): Logger {
    return pino({ level: opts.level, ...(opts.name ? { name: opts.name } : {}) });
}
