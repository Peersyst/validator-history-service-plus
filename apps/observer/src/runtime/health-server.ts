import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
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

    constructor(deps: { logger: Logger; port: number; info: () => HealthInfo }) {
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
                this.logger.info({ port: this.port }, 'health server listening');
                resolve();
            });
        });
    }

    async stop(): Promise<void> {
        await new Promise<void>((resolve, reject) => {
            this.server.close((error) => (error ? reject(error) : resolve()));
        });
    }

    get port(): number {
        const address = this.server.address();
        if (address && typeof address === 'object') {
            return (address as AddressInfo).port;
        }
        return this.configuredPort;
    }
}
