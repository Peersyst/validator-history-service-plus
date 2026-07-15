/**
 * Valid XRPL public-key algorithm prefixes for 33-byte keys: 0xED for ed25519 and 0x02/0x03 for
 * compressed secp256k1. Base58 and hex codecs only validate checksum, token, and length, so key
 * parsers must check the algorithm prefix themselves before accepting a payload as a public key.
 */
export function isValidPublicKeyPrefix(firstByte: number | undefined): boolean {
    return firstByte === 0xed || firstByte === 0x02 || firstByte === 0x03;
}
