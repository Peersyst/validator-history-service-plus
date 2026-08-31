import type {
    AmendmentVoteSetObservation,
    CorroboratedLedgerBranch,
    ManifestObservation,
    NodeProbeObservation,
    NodePublicKey,
    ObserverStatusObservation,
    StreamNetworkMismatchObservation,
    ValidationObservation,
    ValidatorStatusObservation,
} from '@vhs-plus/domain';
import type { CollectorEvent } from './collector-events.ts';

/**
 * A fact is one irreducible observation the observer sends to persistence, such as one observed
 * validation or one corroborated ledger branch. The shape describes retention and backpressure behavior:
 * `sample` facts are repeated observations that may be dropped, while `changelog` facts record value
 * changes and must not be dropped.
 */
export type FactShape = 'sample' | 'changelog';

/**
 * Semantic identities accepted by the append-only writer. These values identify queued fact families,
 * not physical PostgreSQL tables. Postgres owns the mapping from each fact type to its repository workflow.
 */
export const FactType = Object.freeze({
    ledgerBranch: 'ledger_branch',
    validation: 'validation',
    manifest: 'manifest',
    validatorStatus: 'validator_status',
    amendmentVote: 'amendment_vote',
    nodeProbe: 'node_probe',
    observerStatus: 'observer_status',
    collectorEvent: 'collector_event',
    unlProbeResult: 'unl_probe_result',
    streamNetworkMismatch: 'stream_network_mismatch',
} as const);

export type FactType = (typeof FactType)[keyof typeof FactType];

/** One manifest observation plus the stream node that relayed it, when it came from a stream. */
export interface ManifestFactPayload {
    readonly manifest: ManifestObservation;
    readonly reportingNodePublicKey: NodePublicKey | null;
}

type FactPayloadByType = {
    readonly [FactType.ledgerBranch]: CorroboratedLedgerBranch;
    readonly [FactType.validation]: ValidationObservation;
    readonly [FactType.manifest]: ManifestFactPayload;
    readonly [FactType.validatorStatus]: ValidatorStatusObservation;
    readonly [FactType.amendmentVote]: AmendmentVoteSetObservation;
    readonly [FactType.nodeProbe]: NodeProbeObservation;
    readonly [FactType.observerStatus]: ObserverStatusObservation;
    readonly [FactType.collectorEvent]: CollectorEvent;
    readonly [FactType.unlProbeResult]: CollectorEvent;
    readonly [FactType.streamNetworkMismatch]: StreamNetworkMismatchObservation;
};

/** The one retention shape of each semantic fact type. Callers cannot provide or override it. */
export const shapeByFactType = Object.freeze({
    [FactType.ledgerBranch]: 'changelog',
    [FactType.validation]: 'sample',
    [FactType.manifest]: 'changelog',
    [FactType.validatorStatus]: 'changelog',
    [FactType.amendmentVote]: 'changelog',
    [FactType.nodeProbe]: 'sample',
    [FactType.observerStatus]: 'sample',
    [FactType.collectorEvent]: 'sample',
    [FactType.unlProbeResult]: 'changelog',
    [FactType.streamNetworkMismatch]: 'changelog',
} as const satisfies Readonly<Record<FactType, FactShape>>);

type FactEnvelope<Type extends FactType, Payload> = {
    readonly factType: Type;
    readonly payload: Payload;
};

/** A fact for one specific semantic type. The fact type decides the payload type. */
export type FactForType<Type extends FactType> = FactEnvelope<Type, FactPayloadByType[Type]>;

/** Any fact the writer can queue. Narrow on `factType` to get the matching payload. */
export type Fact = {
    readonly [Type in FactType]: FactForType<Type>;
}[FactType];

type FactBatchForType<Type extends FactType> = {
    readonly factType: Type;
    readonly facts: readonly FactForType<Type>[];
};

/** One same-type batch the writer hands to persistence. */
export type FactBatch = {
    readonly [Type in FactType]: FactBatchForType<Type>;
}[FactType];

/**
 * One flush of one fact type. This is the writer-to-persistence seam: a persistence adapter maps the
 * semantic type to its repository workflow, so the writer stays IO-free and decoupled from SQL.
 */
export type PersistFactBatch = (batch: FactBatch) => Promise<void>;

type FactTypeName = keyof typeof FactType;
type QueuedFactFactory = {
    readonly [Name in FactTypeName]: (
        payload: FactPayloadByType[(typeof FactType)[Name]],
    ) => FactForType<(typeof FactType)[Name]>;
};

/** Construct typed queue envelopes without exposing routing identifiers to producers. */
export const queuedFact = Object.freeze({
    ledgerBranch: (payload) => fact(FactType.ledgerBranch, payload),
    validation: (payload) => fact(FactType.validation, payload),
    manifest: (payload) => fact(FactType.manifest, payload),
    validatorStatus: (payload) => fact(FactType.validatorStatus, payload),
    amendmentVote: (payload) => fact(FactType.amendmentVote, payload),
    nodeProbe: (payload) => fact(FactType.nodeProbe, payload),
    observerStatus: (payload) => fact(FactType.observerStatus, payload),
    collectorEvent: (payload) => fact(FactType.collectorEvent, payload),
    unlProbeResult: (payload) => fact(FactType.unlProbeResult, payload),
    streamNetworkMismatch: (payload) => fact(FactType.streamNetworkMismatch, payload),
} satisfies QueuedFactFactory);

function fact<Type extends FactType>(factType: Type, payload: FactPayloadByType[Type]): FactForType<Type> {
    return { factType, payload };
}
