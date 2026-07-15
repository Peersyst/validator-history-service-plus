// Ephemeral node keypair generation for the probe handshake. This lives in packages/xrpl because
// ripple-keypairs / ripple-address-codec are already dependencies here. The apps/observer package must never gain
// a ripple-* dependency, so it calls this once and passes the keypair down.
import { encodeNodePublic } from 'ripple-address-codec';
import { deriveKeypair, generateSeed } from 'ripple-keypairs';
import type { HandshakeKeypair } from './handshake.ts';

/**
 * Generate one ephemeral secp256k1 node keypair (rippled requires secp256k1 for node identity keys)
 * and the canonical base58 node public string. No UNL membership or registration is needed: a peer
 * crawler connects with a fresh key. Returns both the hex handshake keypair and the base58 form the
 * upgrade request's `Public-Key` header carries.
 */
export function generateProbeKeypair(): { readonly keypair: HandshakeKeypair; readonly nodePublicKeyBase58: string } {
    const seed = generateSeed({ algorithm: 'ecdsa-secp256k1' });
    const keypair = deriveKeypair(seed);
    const nodePublicKeyBase58 = encodeNodePublic(Buffer.from(keypair.publicKey, 'hex'));
    return { keypair, nodePublicKeyBase58 };
}
