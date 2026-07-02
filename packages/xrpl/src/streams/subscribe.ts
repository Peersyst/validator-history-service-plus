import { asRecord } from '../value-parsers.ts';

/** The public streams every stream session subscribes to. */
export const SUBSCRIBE_STREAMS = ['manifests', 'validations', 'ledger'] as const;

/** The request id used to match the subscribe acknowledgement. */
export const SUBSCRIBE_ID = 1;

/** Serialize the public subscribe command the client sends as soon as a socket opens. */
export function buildSubscribeMessage(id: number = SUBSCRIBE_ID): string {
    return JSON.stringify({ id, command: 'subscribe', streams: SUBSCRIBE_STREAMS });
}

/** True when a message is the successful acknowledgement of the subscribe command with this id. */
export function isSubscribeSuccess(json: unknown, id: number): boolean {
    const record = asRecord(json);
    return record !== null && record.id === id && record.type === 'response' && record.status === 'success';
}

/** True when a message is a non-success response to the subscribe command with this id. */
export function isSubscribeRejection(json: unknown, id: number): boolean {
    const record = asRecord(json);
    return record !== null && record.id === id && record.type === 'response' && record.status !== 'success';
}
