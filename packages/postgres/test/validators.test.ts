import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import { eq, sql } from 'drizzle-orm';
import { validationPartitionName } from '../src/validation-partitioning.ts';
import type { Db } from '../src/db.ts';
import { acquireValidationRetentionExclusiveLock } from '../src/repositories/validation-retention.ts';
import * as validationRepository from '../src/repositories/validators.ts';
import {
    collectorEvent,
    validation,
    validationRetentionState,
    validator,
    validatorStatus,
} from '../src/schema/index.ts';
import { ledgerIndex, serverVersion, validatorKey } from './support/repository-fixtures.ts';
import {
    deferred,
    describeDb,
    ensureValidationPartition,
    firstRow,
    startTestDb,
    truncateAll,
    waitForConcurrentLockWait,
    type TestDb,
} from './support/pg.ts';

const validators = {
    ...validationRepository,
    insertValidations(db: Db, rows: Parameters<typeof validationRepository.insertValidations>[1]): Promise<void> {
        return validationRepository.insertValidations(db, rows, {
            observedAt: new Date('2026-04-01T00:00:00.000Z'),
        });
    },
};

// Read the range bounds of a validation partition from the catalog, or null when it does not exist.
// pg_get_expr renders a range partition bound as `FOR VALUES FROM ('<start>') TO ('<end>')`.
async function validationPartitionBound(db: Db, ledgerStart: number): Promise<string | null> {
    const name = validationPartitionName(ledgerStart);
    const result = await db.execute(
        sql`select pg_get_expr(c.relpartbound, c.oid) as bound from pg_class c where c.relname = ${name}`,
    );
    return (result.rows[0] as { bound: string | null } | undefined)?.bound ?? null;
}

describeDb('validators', () => {
    let h: TestDb;

    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
    });

    afterAll(async () => {
        await h?.stop();
    });

    it('insertValidatorIdentities is idempotent and keeps the first first_seen', async () => {
        const t1 = new Date('2026-01-01T00:00:00.000Z');
        const t2 = new Date('2026-02-01T00:00:00.000Z');
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t2 }]);
        const rows = await h.db.select().from(validator).where(eq(validator.masterKey, 'V1'));
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).firstSeen.toISOString()).toBe(t1.toISOString());
    });

    it('insertValidations is idempotent on the primary key', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        const row = {
            validatorMasterKey: 'V1',
            ledgerIndex: 10,
            ledgerHash: 'A'.repeat(64),
            status: 'full' as const,
            arrivalTime: new Date(),
        };
        await validators.insertValidations(h.db, [row]);
        await validators.insertValidations(h.db, [row]);
        const rows = await h.db.select().from(validation);
        expect(rows).toHaveLength(1);
    });

    it('insertValidations promotes partial to full without downgrading a full row', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await validators.insertValidations(h.db, [
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 10,
                ledgerHash: 'A'.repeat(64),
                status: 'partial',
                arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
            },
        ]);
        await validators.insertValidations(h.db, [
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 10,
                ledgerHash: 'A'.repeat(64),
                status: 'full',
                signingTime: new Date('2026-01-01T00:00:02.000Z'),
                arrivalTime: new Date('2026-01-01T00:00:03.000Z'),
            },
        ]);
        await validators.insertValidations(h.db, [
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 10,
                ledgerHash: 'A'.repeat(64),
                status: 'partial',
                arrivalTime: new Date('2026-01-01T00:00:04.000Z'),
            },
        ]);
        const row = firstRow(await h.db.select().from(validation));
        expect(row.status).toBe('full');
        expect(row.signingTime?.toISOString()).toBe('2026-01-01T00:00:02.000Z');
        expect(row.arrivalTime.toISOString()).toBe('2026-01-01T00:00:03.000Z');
    });

    it('insertValidations folds in-batch duplicates with full winning over partial', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await validators.insertValidations(h.db, [
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 10,
                ledgerHash: 'A'.repeat(64),
                status: 'partial',
                arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
            },
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 10,
                ledgerHash: 'A'.repeat(64),
                status: 'full',
                arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
            },
        ]);
        const rows = await h.db.select().from(validation);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).status).toBe('full');
    });

    it('insertValidations full-beats-partial fold commutes: [full, partial] yields full', async () => {
        // Mirror of the [partial, full] fold above with the batch order reversed. The merge must
        // be order-independent, so full still wins when it arrives before the partial in the batch.
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await validators.insertValidations(h.db, [
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 10,
                ledgerHash: 'A'.repeat(64),
                status: 'full',
                signingTime: new Date('2026-01-01T00:00:02.000Z'),
                arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
            },
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 10,
                ledgerHash: 'A'.repeat(64),
                status: 'partial',
                arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
            },
        ]);
        const rows = await h.db.select().from(validation);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).status).toBe('full');
        expect(firstRow(rows).signingTime?.toISOString()).toBe('2026-01-01T00:00:02.000Z');
    });

    it('insertValidations keeps full when a partial arrives in a later write (full-then-partial DB order)', async () => {
        // Cross-write commutativity: a full row already persisted must not be downgraded by a
        // later partial for the same (validator, ledger, hash).
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await validators.insertValidations(h.db, [
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 10,
                ledgerHash: 'A'.repeat(64),
                status: 'full',
                signingTime: new Date('2026-01-01T00:00:02.000Z'),
                arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
            },
        ]);
        await validators.insertValidations(h.db, [
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 10,
                ledgerHash: 'A'.repeat(64),
                status: 'partial',
                arrivalTime: new Date('2026-01-01T00:00:04.000Z'),
            },
        ]);
        const row = firstRow(await h.db.select().from(validation));
        expect(row.status).toBe('full');
        expect(row.signingTime?.toISOString()).toBe('2026-01-01T00:00:02.000Z');
    });

    it('insertValidations creates the aligned partition covering the batch and lands the row', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        // Ledger 600 aligns down to the 512-wide partition starting at 512.
        await validators.insertValidations(h.db, [
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 600,
                ledgerHash: 'A'.repeat(64),
                status: 'full',
                arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
            },
        ]);
        expect(await validationPartitionBound(h.db, 512)).toBe("FOR VALUES FROM ('512') TO ('1024')");
        const rows = await h.db.select().from(validation).where(eq(validation.ledgerIndex, 600));
        expect(rows).toHaveLength(1);
    });

    it('insertValidations straddling an alignment boundary creates two partitions and lands all rows', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        // 511 falls in the [0, 512) partition, 512 opens the [512, 1024) partition.
        await validators.insertValidations(h.db, [
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 511,
                ledgerHash: 'A'.repeat(64),
                status: 'full',
                arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
            },
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 512,
                ledgerHash: 'A'.repeat(64),
                status: 'full',
                arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
            },
        ]);
        expect(await validationPartitionBound(h.db, 0)).toBe("FOR VALUES FROM ('0') TO ('512')");
        expect(await validationPartitionBound(h.db, 512)).toBe("FOR VALUES FROM ('512') TO ('1024')");
        expect(await h.db.select().from(validation)).toHaveLength(2);
    });

    it('insertValidations reads the classified floor after waiting while the lower raw partition stays attached', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await ensureValidationPartition(h.db, 511);
        await h.db.insert(validationRetentionState).values({
            rawFloorLedgerIndex: 0,
            classifiedFloorLedgerIndex: 0,
        });

        const classifierReady = deferred();
        const releaseClassifier = deferred();
        const classifier = h.db.transaction(async (tx) => {
            await acquireValidationRetentionExclusiveLock(tx);
            await tx
                .update(validationRetentionState)
                .set({ classifiedFloorLedgerIndex: 512 })
                .where(eq(validationRetentionState.singleton, true));
            classifierReady.resolve();
            await releaseClassifier.promise;
        });
        await classifierReady.promise;

        const writer = validators.insertValidations(h.db, [
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 511,
                ledgerHash: 'A'.repeat(64),
                status: 'full',
                arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
            },
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 512,
                ledgerHash: 'B'.repeat(64),
                status: 'full',
                arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
            },
        ]);
        try {
            await waitForConcurrentLockWait(h.db);
            releaseClassifier.resolve();
            await classifier;
            await writer;
        } finally {
            releaseClassifier.resolve();
            await classifier.catch(() => undefined);
            await writer.catch(() => undefined);
        }

        expect(await validationPartitionBound(h.db, 0)).toBe("FOR VALUES FROM ('0') TO ('512')");
        expect(await h.db.select().from(validation)).toEqual([expect.objectContaining({ ledgerIndex: 512 })]);
        expect(await h.db.select().from(validationRetentionState)).toEqual([
            expect.objectContaining({ rawFloorLedgerIndex: 0, classifiedFloorLedgerIndex: 512 }),
        ]);
        expect(await h.db.select().from(collectorEvent)).toEqual([
            expect.objectContaining({
                kind: 'validation_rejected',
                ledgerIndex: 511,
                reason: 'below_raw_floor',
                count: 1,
            }),
        ]);
    });

    it('insertValidations replay across a partition boundary stays idempotent and keeps full over partial', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        const partialLow = {
            validatorMasterKey: 'V1',
            ledgerIndex: 500,
            ledgerHash: 'A'.repeat(64),
            status: 'partial' as const,
            arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
        };
        const fullHigh = {
            validatorMasterKey: 'V1',
            ledgerIndex: 513,
            ledgerHash: 'A'.repeat(64),
            status: 'full' as const,
            signingTime: new Date('2026-01-01T00:00:02.000Z'),
            arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
        };
        // First write splits across [0, 512) and [512, 1024). The replay adds a full for the low
        // ledger and a partial for the high ledger: the low row promotes, the high row holds full.
        await validators.insertValidations(h.db, [partialLow, fullHigh]);
        await validators.insertValidations(h.db, [
            { ...partialLow, status: 'full', signingTime: new Date('2026-01-01T00:00:03.000Z') },
            {
                ...fullHigh,
                status: 'partial',
                signingTime: null,
                arrivalTime: new Date('2026-01-01T00:00:09.000Z'),
            },
        ]);
        const rows = await h.db.select().from(validation).orderBy(validation.ledgerIndex);
        expect(rows.map((r) => [r.ledgerIndex, r.status])).toEqual([
            [500, 'full'],
            [513, 'full'],
        ]);
        // The high full row keeps its own signing time, unshaken by the later partial replay.
        expect(rows[1]?.signingTime?.toISOString()).toBe('2026-01-01T00:00:02.000Z');
    });

    const masterKey = validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf');

    it('recordValidatorStatusObservations anchors validators and appends only changed versions', async () => {
        const first = {
            validatorMasterKey: masterKey,
            changedAt: new Date('2026-05-01T00:00:03.000Z'),
            version: serverVersion('1'),
            flagLedgerIndex: ledgerIndex(256),
        };
        await validators.recordValidatorStatusObservations(h.db, [
            first,
            { ...first, changedAt: new Date('2026-05-01T00:00:04.000Z'), flagLedgerIndex: ledgerIndex(512) },
            {
                ...first,
                changedAt: new Date('2026-05-01T00:00:05.000Z'),
                version: serverVersion('2'),
                flagLedgerIndex: ledgerIndex(768),
            },
        ]);

        const rows = await h.db.select().from(validatorStatus).orderBy(validatorStatus.flagLedgerIndex);
        expect(rows).toHaveLength(2);
        expect(rows.map((row) => row.version)).toEqual(['1', '2']);
    });

    it('recordValidatorStatusObservations is idempotent on exact replay', async () => {
        const first = {
            validatorMasterKey: masterKey,
            changedAt: new Date('2026-05-01T00:00:03.000Z'),
            version: serverVersion('1'),
            flagLedgerIndex: ledgerIndex(256),
        };
        await validators.recordValidatorStatusObservations(h.db, [first]);
        await validators.recordValidatorStatusObservations(h.db, [first]);
        const rows = await h.db.select().from(validatorStatus);
        expect(rows).toHaveLength(1);
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    it('recordValidatorStatusObservations records an in-batch same-flag version conflict', async () => {
        const base = {
            validatorMasterKey: masterKey,
            flagLedgerIndex: ledgerIndex(512),
        };
        await validators.recordValidatorStatusObservations(h.db, [
            { ...base, changedAt: new Date('2026-05-01T00:00:03.000Z'), version: serverVersion('1') },
            { ...base, changedAt: new Date('2026-05-01T00:00:04.000Z'), version: serverVersion('9') },
        ]);
        const rows = await h.db.select().from(validatorStatus);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).version).toBe('1');
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('validator_status_conflict');
    });

    it('recordValidatorStatusObservations keeps both rows when one changedAt spans two flag ledgers', async () => {
        const changedAt = new Date('2026-05-01T00:00:03.000Z');
        // A changed version at flag 256 then flag 512 both carry the same changedAt. The flag ledger
        // is the row identity now, so both rows survive instead of colliding on a shared changed_at.
        await validators.recordValidatorStatusObservations(h.db, [
            {
                validatorMasterKey: masterKey,
                changedAt,
                version: serverVersion('1'),
                flagLedgerIndex: ledgerIndex(256),
            },
            {
                validatorMasterKey: masterKey,
                changedAt,
                version: serverVersion('2'),
                flagLedgerIndex: ledgerIndex(512),
            },
        ]);
        const rows = await h.db.select().from(validatorStatus).orderBy(validatorStatus.flagLedgerIndex);
        expect(rows.map((r) => [r.flagLedgerIndex, r.version])).toEqual([
            [256, '1'],
            [512, '2'],
        ]);
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    it('recordValidatorStatusObservations rejects conflicting versions for the same flag ledger', async () => {
        const first = {
            validatorMasterKey: masterKey,
            changedAt: new Date('2026-05-01T00:00:03.000Z'),
            version: serverVersion('1'),
            flagLedgerIndex: ledgerIndex(256),
        };
        await validators.recordValidatorStatusObservations(h.db, [first]);

        await validators.recordValidatorStatusObservations(h.db, [
            {
                ...first,
                changedAt: new Date('2026-05-01T00:00:04.000Z'),
                version: serverVersion('2'),
            },
        ]);
        const rows = await h.db.select().from(validatorStatus);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).version).toBe('1');
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('validator_status_conflict');
    });
});
