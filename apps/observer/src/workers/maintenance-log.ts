import type { LogFields, Logger } from '../runtime/logger.ts';

// Periodic-maintenance logging policy: steady-state ticks do no work and stay at debug,
// info is reserved for ticks that did real work.
export function logMaintenanceOutcome(logger: Logger, didWork: boolean, fields: LogFields, message: string): void {
    if (didWork) {
        logger.info(fields, message);
    } else {
        logger.debug(fields, message);
    }
}
