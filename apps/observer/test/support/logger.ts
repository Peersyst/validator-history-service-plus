import type { Logger } from '../../src/runtime/logger.ts';

/**
 * A no-op {@link Logger} for tests that need the logger dependency wired but assert nothing on its output.
 * Shared so plain silent loggers do not get hand-rolled per file. Tests that assert on log calls keep
 * their own recording fakes.
 */
export const silentLogger: Logger = {
    debug() {},
    info() {},
    warn() {},
    error() {},
};
