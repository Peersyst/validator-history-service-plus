import { createServer, type Server } from 'node:http';
import type { Component } from './lifecycle.ts';
import type { Logger } from './logger.ts';

export interface HealthInfo {
    status: 'ok';
    uptimeSeconds: number;
    version: string;
    network: string;
}

export class HealthServer implements Component {
    readonly name = 'health-server';
    private readonly logger: Logger;
    private readonly configuredPort: number;
    private readonly info: () => HealthInfo;
    private readonly server: Server;

    constructor(deps: { readonly logger: Logger; readonly port: number; readonly info: () => HealthInfo }) {
        this.logger = deps.logger;
        this.configuredPort = deps.port;
        this.info = deps.info;
        this.server = createServer((req, res) => {
            if (req.method === 'GET' && req.url === '/healthz') {
                const body = JSON.stringify(this.info());
                res.writeHead(200, { 'content-type': 'application/json' });
                res.end(body);
                return;
            }
            res.writeHead(404, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ error: 'not found' }));
        });
    }

    async start(): Promise<void> {
        await new Promise<void>((resolve, reject) => {
            this.server.once('error', reject);
            this.server.listen(this.configuredPort, () => {
                this.server.removeListener('error', reject);
                // A socket error after listen must not become an unhandled error that crashes the
                // process, so a persistent listener logs it for the server's lifetime, separate from
                // the one-shot listen-failure rejection above.
                this.server.on('error', this.onServerError);
                this.logger.info({ module: 'health-server', data: { port: this.port } }, 'health server listening');
                resolve();
            });
        });
    }

    private readonly onServerError = (error: Error): void => {
        this.logger.error({ module: 'health-server', err: error }, 'health server error after listen');
    };

    async stop(): Promise<void> {
        this.server.removeListener('error', this.onServerError);
        await new Promise<void>((resolve, reject) => {
            this.server.close((error) => (error ? reject(error) : resolve()));
        });
    }

    get port(): number {
        const address = this.server.address();
        if (address && typeof address === 'object') {
            return address.port;
        }
        return this.configuredPort;
    }
}
