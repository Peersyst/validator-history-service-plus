import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { spawn } from 'node:child_process';
import process from 'node:process';

const secretsDirectory = process.env.SECRETS_DIR ?? '/mnt/secrets-store';

try {
    process.env.DATABASE_URL = await readFile(join(secretsDirectory, 'DATABASE_URL'), 'utf8');
} catch {
    process.stderr.write('Failed to load required migration configuration\n');
    process.exit(1);
}

const child = spawn('pnpm', ['db:migrate'], {
    env: process.env,
    stdio: 'inherit',
});

for (const signal of ['SIGINT', 'SIGTERM']) {
    process.on(signal, () => child.kill(signal));
}

child.on('error', () => {
    process.stderr.write('Failed to start database migration\n');
    process.exitCode = 1;
});
child.on('exit', (code, signal) => {
    if (signal !== null) {
        process.kill(process.pid, signal);
        return;
    }
    process.exitCode = code ?? 1;
});
