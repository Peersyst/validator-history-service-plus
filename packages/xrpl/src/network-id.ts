export const MAX_XRPL_NETWORK_ID = 0xffffffff;

export function parseXrplNetworkId(input: unknown): number | null {
    return typeof input === 'number' && Number.isInteger(input) && input >= 0 && input <= MAX_XRPL_NETWORK_ID
        ? input
        : null;
}
