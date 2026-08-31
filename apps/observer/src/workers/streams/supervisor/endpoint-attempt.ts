import type { NodeConnectionCloseReason } from '@vhs-plus/domain';
import {
    advertisedStreamUrls,
    candidateStreamUrls,
    streamNetworkMismatchOf,
    type ConnectedXrplStream,
    type StreamEndpointCandidate,
    type StreamEndpointDefaults,
    type StreamIdentityFailureReason,
    type XrplStreamClient,
} from '@vhs-plus/xrpl';
import type { Logger } from '../../../runtime/logger.ts';

export type EndpointAttemptFailure =
    | { readonly kind: 'connect-failed' }
    | { readonly kind: 'identity-failed'; readonly reason: StreamIdentityFailureReason }
    | ({ readonly kind: 'network-mismatch' } & EndpointNetworkMismatch)
    | { readonly kind: 'subscribe-failed' };

export interface EndpointNetworkMismatch {
    readonly endpointUrl: string;
    readonly expectedNetworkId: number;
    readonly actualNetworkId: number;
    readonly observedAt: Date;
}

export interface SubscribedEndpoint<Session> {
    readonly url: string;
    readonly preferredIp: string;
    readonly stream: ConnectedXrplStream;
    activate(session: Session): void;
    deliverPendingMessage(): void;
    takePendingNetworkMismatch(): EndpointNetworkMismatch | null;
    readonly pendingDisconnect: { reason: NodeConnectionCloseReason; closeCode: number | null } | null;
}

export type EndpointAttemptOutcome<Session> =
    | {
          readonly kind: 'subscribed';
          readonly endpoint: SubscribedEndpoint<Session>;
          readonly attemptedUrls: number;
          readonly networkMismatches: readonly EndpointNetworkMismatch[];
      }
    | {
          readonly kind: 'failed';
          readonly failure: EndpointAttemptFailure;
          readonly attemptedUrls: number;
          readonly networkMismatches: readonly EndpointNetworkMismatch[];
      }
    | { readonly kind: 'cancelled' };

interface EndpointAttemptArgs<Session> {
    readonly candidate: StreamEndpointCandidate;
    readonly endpointDefaults: StreamEndpointDefaults;
    readonly lastGoodUrl: string | null;
    readonly previousFailures: number;
    readonly signal: AbortSignal;
    readonly client: XrplStreamClient;
    readonly expectedNetworkId: number | null;
    readonly logger: Logger;
    readonly now: () => Date;
    readonly isCurrent: () => boolean;
    readonly onMessage: (session: Session, json: unknown) => void;
    readonly onDisconnect: (session: Session, reason: NodeConnectionCloseReason, closeCode: number | null) => void;
}

type EndpointAttemptResult<Session> =
    | { readonly kind: 'subscribed'; readonly endpoint: SubscribedEndpoint<Session> }
    | { readonly kind: 'failed'; readonly failure: EndpointAttemptFailure };

// A pair avoids serial timeout multiplication without the legacy collector's unbounded socket storm.
// The node-level concurrency limit still bounds aggregate fanout, and the loser is cancelled as soon
// as one endpoint subscribes.
const ENDPOINT_RACE_WIDTH = 2;
const FAST_STREAM_PORTS = [51233, 6006, 6005] as const;
const FAST_STREAM_PORT_SET = new Set<number>(FAST_STREAM_PORTS);
const STREAM_PORT_PRIORITY_BY_PORT = new Map<number, number>(
    FAST_STREAM_PORTS.map((port, priority) => [port, priority]),
);

export function isCandidateEndpointUrl(
    candidate: StreamEndpointCandidate,
    endpointDefaults: StreamEndpointDefaults,
    url: string,
): boolean {
    const advertisedEndpoints = candidate.source === 'direct' ? (candidate.advertisedEndpoints ?? []) : [];
    return candidateStreamUrls(candidate.ip, endpointDefaults, advertisedEndpoints).includes(url);
}

/** Find one subscribed transport endpoint without publishing it as an active observer session. */
export async function attemptSubscribedEndpoint<Session>(
    args: EndpointAttemptArgs<Session>,
): Promise<EndpointAttemptOutcome<Session>> {
    const urlGroups = endpointUrlGroups(args);
    let attemptedUrls = 0;
    let sawSubscribeStage = false;
    let lastIdentityReason: StreamIdentityFailureReason | null = null;
    const networkMismatches: EndpointNetworkMismatch[] = [];

    for (const urls of urlGroups) {
        for (let offset = 0; offset < urls.length; offset += ENDPOINT_RACE_WIDTH) {
            if (args.signal.aborted) {
                return { kind: 'cancelled' };
            }
            const batch = urls.slice(offset, offset + ENDPOINT_RACE_WIDTH);
            attemptedUrls += batch.length;
            const raced = await raceEndpointBatch(args, batch);
            sawSubscribeStage ||= raced.sawSubscribeStage;
            lastIdentityReason = raced.lastIdentityReason ?? lastIdentityReason;
            networkMismatches.push(...raced.networkMismatches);
            if (raced.endpoint !== null) {
                return { kind: 'subscribed', endpoint: raced.endpoint, attemptedUrls, networkMismatches };
            }
        }
    }

    if (args.signal.aborted) {
        return { kind: 'cancelled' };
    }
    return {
        kind: 'failed',
        attemptedUrls,
        failure: aggregateEndpointFailure(networkMismatches.at(-1) ?? null, lastIdentityReason, sawSubscribeStage),
        networkMismatches,
    };
}

function aggregateEndpointFailure(
    networkMismatch: EndpointNetworkMismatch | null,
    lastIdentityReason: StreamIdentityFailureReason | null,
    sawSubscribeStage: boolean,
): EndpointAttemptFailure {
    if (networkMismatch !== null) {
        return { kind: 'network-mismatch', ...networkMismatch };
    }
    if (lastIdentityReason !== null) {
        return { kind: 'identity-failed', reason: lastIdentityReason };
    }
    if (sawSubscribeStage) {
        return { kind: 'subscribe-failed' };
    }
    return { kind: 'connect-failed' };
}

function endpointUrlGroups(
    args: Pick<EndpointAttemptArgs<unknown>, 'candidate' | 'endpointDefaults' | 'lastGoodUrl' | 'previousFailures'>,
): readonly (readonly string[])[] {
    const { candidate } = args;
    const advertisedEndpoints =
        candidate.source === 'direct'
            ? (candidate.advertisedEndpoints ?? []).filter(({ scheme }) =>
                  args.endpointDefaults.protocols.includes(scheme),
              )
            : [];
    const advertisedUrls = prioritizeStreamUrls(advertisedStreamUrls(candidate.ip, advertisedEndpoints));
    const advertisedSet = new Set(advertisedUrls);
    const fallbackUrls = prioritizeStreamUrls(
        candidateStreamUrls(candidate.ip, args.endpointDefaults).filter((url) => !advertisedSet.has(url)),
    );
    const secureAdvertisedUrls = advertisedUrls.filter((url) => parseStreamUrl(url).protocol === 'wss:');
    const plaintextAdvertisedUrls = advertisedUrls.filter((url) => parseStreamUrl(url).protocol === 'ws:');
    const secureFallbackUrls = fallbackUrls.filter((url) => parseStreamUrl(url).protocol === 'wss:');
    const plaintextFallbackUrls = fallbackUrls.filter((url) => parseStreamUrl(url).protocol === 'ws:');
    const secureFallbackAttemptUrls =
        args.previousFailures === 0 ? initialSurveyUrls(secureFallbackUrls) : secureFallbackUrls;
    const secureUrls = [...secureAdvertisedUrls, ...secureFallbackAttemptUrls];
    const plaintextUrls = [...plaintextAdvertisedUrls, ...plaintextFallbackUrls];

    if (args.lastGoodUrl === null) {
        return [secureAdvertisedUrls, secureFallbackAttemptUrls, plaintextAdvertisedUrls, plaintextFallbackUrls];
    }
    return args.lastGoodUrl.startsWith('wss:')
        ? [prioritizeLastGoodUrl(secureUrls, args.lastGoodUrl), plaintextUrls]
        : [secureUrls, prioritizeLastGoodUrl(plaintextUrls, args.lastGoodUrl)];
}

async function raceEndpointBatch<Session>(
    args: EndpointAttemptArgs<Session>,
    urls: readonly string[],
): Promise<{
    readonly endpoint: SubscribedEndpoint<Session> | null;
    readonly sawSubscribeStage: boolean;
    readonly lastIdentityReason: StreamIdentityFailureReason | null;
    readonly networkMismatches: readonly EndpointNetworkMismatch[];
}> {
    const controllers = urls.map(() => new AbortController());
    const abortChildren = () => controllers.forEach((controller) => controller.abort());
    args.signal.addEventListener('abort', abortChildren, { once: true });
    const pending = new Map(
        urls.map((url, index) => {
            const controller = controllers[index];
            if (controller === undefined) {
                throw new Error('endpoint controller missing for candidate URL');
            }
            return [
                index,
                connectEndpoint(args, url, controller.signal).then((result) => ({ index, result })),
            ] as const;
        }),
    );
    const networkMismatches: EndpointNetworkMismatch[] = [];
    let winner: SubscribedEndpoint<Session> | null = null;
    let sawSubscribeStage = false;
    let lastIdentityReason: StreamIdentityFailureReason | null = null;
    const recordFailure = (failure: EndpointAttemptFailure): void => {
        if (failure.kind === 'subscribe-failed') {
            sawSubscribeStage = true;
        } else if (failure.kind === 'identity-failed') {
            lastIdentityReason = failure.reason;
        } else if (failure.kind === 'network-mismatch') {
            const { endpointUrl, expectedNetworkId, actualNetworkId, observedAt } = failure;
            networkMismatches.push({ endpointUrl, expectedNetworkId, actualNetworkId, observedAt });
        }
    };
    try {
        while (pending.size > 0) {
            const settled = await Promise.race(pending.values());
            pending.delete(settled.index);
            if (settled.result.kind === 'subscribed') {
                winner = settled.result.endpoint;
                controllers.forEach((controller, index) => {
                    if (index !== settled.index) controller.abort();
                });
                break;
            }
            recordFailure(settled.result.failure);
        }
        const losers = await Promise.all(pending.values());
        for (const loser of losers) {
            if (loser.result.kind === 'subscribed') {
                loser.result.endpoint.stream.close();
            } else {
                recordFailure(loser.result.failure);
            }
        }
        return { endpoint: winner, sawSubscribeStage, lastIdentityReason, networkMismatches };
    } finally {
        args.signal.removeEventListener('abort', abortChildren);
    }
}

async function connectEndpoint<Session>(
    args: EndpointAttemptArgs<Session>,
    url: string,
    signal: AbortSignal,
): Promise<EndpointAttemptResult<Session>> {
    const node = args.candidate.nodePublicKey;
    const preferredIp = args.candidate.ip;
    let session: Session | undefined;
    const pending: {
        disconnect: { reason: NodeConnectionCloseReason; closeCode: number | null } | null;
        message: { readonly json: unknown } | null;
        networkMismatch: EndpointNetworkMismatch | null;
    } = { disconnect: null, message: null, networkMismatch: null };
    try {
        const outcome = await args.client.connect({
            url,
            expectedNodeKey: node,
            expectedNetworkId: args.expectedNetworkId,
            signal,
            onMessage: (json) => {
                if (session === undefined) {
                    // Every pre-activation frame is screened, not just the one the buffer keeps: a
                    // wrong-network frame arriving behind an ordinary one still has to reject the
                    // endpoint. Only the first mismatch is retained and a mismatch frame is never
                    // buffered for delivery, so this stays a fixed-size record, not a queue.
                    const expected = args.expectedNetworkId;
                    const actual = streamNetworkMismatchOf(json, expected);
                    if (actual !== null && expected !== null) {
                        pending.networkMismatch ??= {
                            endpointUrl: url,
                            expectedNetworkId: expected,
                            actualNetworkId: actual,
                            observedAt: args.now(),
                        };
                        return;
                    }
                    pending.message ??= { json };
                    args.logger.debug(
                        { module: 'streams', data: { node, url } },
                        'buffering first stream message before session activation',
                    );
                    return;
                }
                args.onMessage(session, json);
            },
            onClose: (event) => {
                if (session !== undefined) {
                    args.onDisconnect(session, 'close', event.code);
                    return;
                }
                pending.disconnect ??= { reason: 'close', closeCode: event.code };
            },
            onError: (error) => {
                args.logger.warn(
                    { module: 'streams', data: { node, url, error: String(error) } },
                    'stream socket error',
                );
                if (session !== undefined) {
                    args.onDisconnect(session, 'error', null);
                    return;
                }
                pending.disconnect ??= { reason: 'error', closeCode: null };
            },
        });
        if (outcome.kind !== 'connected') {
            if (outcome.kind === 'network-mismatch') {
                const observedAt = args.now();
                args.logger.debug(
                    { module: 'streams', data: { node, url, error: outcome.error.message } },
                    'endpoint failed',
                );
                return {
                    kind: 'failed',
                    failure: {
                        kind: 'network-mismatch',
                        endpointUrl: url,
                        expectedNetworkId: outcome.expectedNetworkId,
                        actualNetworkId: outcome.actualNetworkId,
                        observedAt,
                    },
                };
            }
            args.logger.debug(
                { module: 'streams', data: { node, url, error: outcome.error.message } },
                'endpoint failed',
            );
            if (outcome.kind === 'identity-failed') {
                return { kind: 'failed', failure: { kind: 'identity-failed', reason: outcome.reason } };
            }
            if (outcome.kind === 'subscribe-failed') {
                return { kind: 'failed', failure: { kind: 'subscribe-failed' } };
            }
            return { kind: 'failed', failure: { kind: 'connect-failed' } };
        }
        const stream = outcome.stream;
        args.logger.debug({ module: 'streams', data: { node, url } }, 'stream subscribed');
        if (signal.aborted || !args.isCurrent()) {
            stream.close();
            return { kind: 'failed', failure: { kind: 'connect-failed' } };
        }
        return {
            kind: 'subscribed',
            endpoint: {
                url,
                preferredIp,
                stream,
                activate(activeSession) {
                    session = activeSession;
                },
                deliverPendingMessage() {
                    const message = pending.message;
                    pending.message = null;
                    if (message !== null && session !== undefined) {
                        args.onMessage(session, message.json);
                    }
                },
                takePendingNetworkMismatch() {
                    const mismatch = pending.networkMismatch;
                    pending.networkMismatch = null;
                    return mismatch;
                },
                get pendingDisconnect() {
                    return pending.disconnect;
                },
            },
        };
    } catch (error: unknown) {
        const message = error instanceof Error ? error.message : String(error);
        args.logger.debug({ module: 'streams', data: { node, url, error: message } }, 'endpoint failed');
        return { kind: 'failed', failure: { kind: 'connect-failed' } };
    }
}

function initialSurveyUrls(urls: readonly string[]): readonly string[] {
    const secureFast = urls.filter((url) => {
        const parsed = parseStreamUrl(url);
        return parsed.protocol === 'wss:' && FAST_STREAM_PORT_SET.has(Number(parsed.port));
    });
    return secureFast.length > 0 ? secureFast : urls;
}

function prioritizeStreamUrls(urls: readonly string[]): readonly string[] {
    return urls
        .map((url, index) => ({ url, index }))
        .sort((a, b) => {
            const aUrl = parseStreamUrl(a.url);
            const bUrl = parseStreamUrl(b.url);
            const aProtocol = aUrl.protocol === 'wss:' ? 0 : 1;
            const bProtocol = bUrl.protocol === 'wss:' ? 0 : 1;
            if (aProtocol !== bProtocol) return aProtocol - bProtocol;
            const aPort = STREAM_PORT_PRIORITY_BY_PORT.get(Number(aUrl.port)) ?? FAST_STREAM_PORTS.length;
            const bPort = STREAM_PORT_PRIORITY_BY_PORT.get(Number(bUrl.port)) ?? FAST_STREAM_PORTS.length;
            return aPort - bPort || a.index - b.index;
        })
        .map(({ url }) => url);
}

function prioritizeLastGoodUrl(urls: readonly string[], lastGoodUrl: string): readonly string[] {
    return urls.includes(lastGoodUrl) ? [lastGoodUrl, ...urls.filter((url) => url !== lastGoodUrl)] : urls;
}

function parseStreamUrl(url: string): URL {
    try {
        return new URL(url);
    } catch (cause: unknown) {
        throw new Error(`invalid generated stream URL: ${url}`, { cause });
    }
}
