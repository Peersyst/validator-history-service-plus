import { parseNodePublicKey, Result } from '@vhs-plus/domain';
import type { NormalizeKey } from './types.ts';

/** The production key normalizer: codec-validated, returning null on unparseable boundary keys. */
export const defaultNormalizeKey: NormalizeKey = (raw) => {
    const result = parseNodePublicKey(raw);
    return Result.isError(result) ? null : result.value;
};
