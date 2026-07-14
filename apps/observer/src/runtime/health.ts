import { createServer, type Server } from 'node:http';
import type { Component } from './lifecycle.ts';
import type { Logger } from './logger.ts';
import type { ReadinessInfo } from './readiness.ts';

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
    private readonly readiness: () => Promise<ReadinessInfo>;
    private readonly server: Server;

    constructor(deps: {
        readonly logger: Logger;
        readonly port: number;
        readonly info: () => HealthInfo;
        readonly readiness: () => Promise<ReadinessInfo>;
    }) {
        this.logger = deps.logger;
        this.configuredPort = deps.port;
        this.info = deps.info;
        this.readiness = deps.readiness;
        this.server = createServer((req, res) => {
            void this.handleRequest(req.method, req.url, (status, body) => {
                res.writeHead(status, { 'content-type': 'application/json' });
                res.end(JSON.stringify(body));
            });
        });
    }

    private async handleRequest(
        method: string | undefined,
        url: string | undefined,
        respond: (status: number, body: unknown) => void,
    ): Promise<void> {
        if (method === 'GET' && url === '/healthz') {
            respond(200, this.info());
            return;
        }
        if (method === 'GET' && url === '/readyz') {
            try {
                const readiness = await this.readiness();
                respond(readiness.status === 'ready' ? 200 : 503, readiness);
            } catch {
                respond(503, { status: 'not_ready' });
            }
            return;
        }
        respond(404, { error: 'not found' });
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
