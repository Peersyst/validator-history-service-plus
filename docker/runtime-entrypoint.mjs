import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import process from 'node:process';

const secretsDirectory = process.env.SECRETS_DIR ?? '/mnt/secrets-store';
const requiredEnvironment = [
    'DATABASE_URL',
    'NETWORK',
    'CRAWL_SEEDS',
    'MANIFEST_RPC_URLS',
    'STREAM_WS_PROTOCOLS',
    'READINESS_MIN_CONNECTED_NODES',
];
const optionalEnvironment = ['NETWORK_ID', 'UNL_PUBLISHERS'];

try {
    for (const name of requiredEnvironment) {
        process.env[name] = await readFile(join(secretsDirectory, name), 'utf8');
    }
    for (const name of optionalEnvironment) {
        try {
            process.env[name] = await readFile(join(secretsDirectory, name), 'utf8');
        } catch (error) {
            if (error?.code !== 'ENOENT') {
                throw error;
            }
        }
    }
    await import('./dist/main.js');
} catch {
    process.stderr.write('Failed to load required runtime configuration\n');
    process.exitCode = 1;
}
