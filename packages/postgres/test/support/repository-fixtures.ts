import {
    classifyManifestSequence,
    parseAmendmentId,
    parseCrawlRunId,
    parseLedgerHash,
    parseLedgerIndex,
    parseManifestSequence,
    parsePublisherMasterPublicKey,
    parseUnlListSequence,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    parseXrplServerVersion,
    Result,
    type CrawlRunId,
    type PublisherMasterPublicKey,
    type ValidatorMasterPublicKey,
} from '@vhs-plus/domain';

export function crawlRunId(value: number): CrawlRunId {
    const result = parseCrawlRunId(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

export function validatorKey(value: string): ValidatorMasterPublicKey {
    const result = parseValidatorMasterPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

export function publisherKey(value: string): PublisherMasterPublicKey {
    const result = parsePublisherMasterPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

export function signingKey(value: string) {
    const result = parseValidatorSigningPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

export function manifestSeq(value: number) {
    const result = parseManifestSequence(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

export function activeManifestSeq(value: number) {
    const classified = classifyManifestSequence(manifestSeq(value));
    if (classified.revoked) {
        throw new Error('active manifest fixture cannot use the revocation sequence');
    }
    return classified.seq;
}

export function revocationManifestSeq() {
    const classified = classifyManifestSequence(manifestSeq(0xffffffff));
    if (!classified.revoked) {
        throw new Error('revocation manifest fixture was classified as active');
    }
    return classified.seq;
}

export function unlListSeq(value: number) {
    const result = parseUnlListSequence(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

export function ledgerIndex(value: number) {
    const result = parseLedgerIndex(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

export function ledgerHash(value: string) {
    const result = parseLedgerHash(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

export function serverVersion(value: string) {
    const result = parseXrplServerVersion(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

export function amendmentId(value: string) {
    const result = parseAmendmentId(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}
