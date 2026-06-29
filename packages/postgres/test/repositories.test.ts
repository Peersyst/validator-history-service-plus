import { describe, it, expect, beforeAll, afterAll, afterEach } from '@jest/globals';
import { eq } from 'drizzle-orm';
import { startTestDb, describeDb, truncateAll, expectRejectsWithCode, firstRow, type TestDb } from './support/pg.ts';
import * as identity from '../src/repositories/identity.ts';
import * as validators from '../src/repositories/validators.ts';
import * as ledgers from '../src/repositories/ledgers.ts';
import * as changelog from '../src/repositories/changelog.ts';
import * as nodes from '../src/repositories/nodes.ts';
import * as unl from '../src/repositories/unl.ts';
import * as ops from '../src/repositories/ops.ts';
import {
    validator,
    amendment,
    amendmentStatus,
    publisher,
    ledger,
    validation,
    validatorStatus,
    amendmentVote,
    manifest,
    nodeGeo,
    node,
    nodeStatus,
    nodeProbe,
    unlList,
    unlListEntry,
    negativeUnl,
    observerStatus,
    crawlRun,
    collectorEvent,
} from '../src/schema/index.ts';

describeDb('repositories', () => {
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

    describe('identity', () => {
        it('insertValidatorIdentities is idempotent and keeps the first first_seen', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-02-01T00:00:00.000Z');
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t1 }]);
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: t2 }]);
            const rows = await h.db.select().from(validator).where(eq(validator.masterKey, 'V1'));
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).firstSeen.toISOString()).toBe(t1.toISOString());
        });

        it('insertNodeIdentities is idempotent and keeps the first first_seen', async () => {
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            await identity.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: t1 }]);
            await identity.insertNodeIdentities(h.db, [
                { publicKey: 'N1', firstSeen: new Date('2026-02-01T00:00:00.000Z') },
            ]);
            const rows = await h.db.select().from(node).where(eq(node.publicKey, 'N1'));
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).firstSeen.toISOString()).toBe(t1.toISOString());
        });

        it('insertAmendmentIds does not clobber existing metadata', async () => {
            await identity.upsertAmendments(h.db, [{ amendmentId: 'A1', name: 'Foo' }]);
            await identity.insertAmendmentIds(h.db, ['A1']);
            const rows = await h.db.select().from(amendment).where(eq(amendment.amendmentId, 'A1'));
            expect(firstRow(rows).name).toBe('Foo');
        });

        it('upsertPublishers updates non-null uri and name on conflict', async () => {
            await identity.upsertPublishers(h.db, [{ publisherId: 'P1', uri: 'a', name: 'one' }]);
            await identity.upsertPublishers(h.db, [{ publisherId: 'P1', uri: 'b', name: null }]);
            const rows = await h.db.select().from(publisher).where(eq(publisher.publisherId, 'P1'));
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).uri).toBe('b');
            expect(firstRow(rows).name).toBe('one');
        });

        it('upsertAmendments updates non-null name on conflict', async () => {
            await identity.upsertAmendments(h.db, [{ amendmentId: 'A1', name: 'Old' }]);
            await identity.upsertAmendments(h.db, [{ amendmentId: 'A1', name: null }]);
            const rows = await h.db.select().from(amendment).where(eq(amendment.amendmentId, 'A1'));
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).name).toBe('Old');
        });

        it('upsertPublishers merges in-batch duplicate keys before writing', async () => {
            await identity.upsertPublishers(h.db, [
                { publisherId: 'P1', uri: 'a', name: null },
                { publisherId: 'P1', uri: null, name: 'one' },
            ]);
            const rows = await h.db.select().from(publisher).where(eq(publisher.publisherId, 'P1'));
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).uri).toBe('a');
            expect(firstRow(rows).name).toBe('one');
        });

        it('upsertAmendments merges in-batch duplicate keys before writing', async () => {
            await identity.upsertAmendments(h.db, [
                { amendmentId: 'A1', name: null },
                { amendmentId: 'A1', name: 'Feature' },
            ]);
            const rows = await h.db.select().from(amendment).where(eq(amendment.amendmentId, 'A1'));
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).name).toBe('Feature');
        });
    });

    describe('validators and ledgers', () => {
        it('insertValidations is idempotent on the primary key', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            const row = {
                validatorMasterKey: 'V1',
                ledgerIndex: 10,
                ledgerHash: 'H',
                status: 'full' as const,
                arrivalTime: new Date(),
            };
            await validators.insertValidations(h.db, [row]);
            await validators.insertValidations(h.db, [row]);
            const rows = await h.db.select().from(validation);
            expect(rows).toHaveLength(1);
        });

        it('insertValidations promotes partial to full without downgrading a full row', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'H',
                    status: 'partial',
                    arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
                },
            ]);
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'H',
                    status: 'full',
                    signingTime: new Date('2026-01-01T00:00:02.000Z'),
                    arrivalTime: new Date('2026-01-01T00:00:03.000Z'),
                },
            ]);
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'H',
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
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await validators.insertValidations(h.db, [
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'H',
                    status: 'partial',
                    arrivalTime: new Date('2026-01-01T00:00:01.000Z'),
                },
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: 'H',
                    status: 'full',
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                },
            ]);
            const rows = await h.db.select().from(validation);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).status).toBe('full');
        });

        it('insertLedgers is idempotent on ledger_index for the same hash', async () => {
            const row = { ledgerIndex: 5, closeTime: new Date(), ledgerHash: 'H', txnCount: 3 };
            await ledgers.insertLedgers(h.db, [row]);
            await ledgers.insertLedgers(h.db, [{ ...row, txnCount: 99 }]);
            const rows = await h.db.select().from(ledger);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).txnCount).toBe(3); // first write wins
            expect(firstRow(rows).forkDetected).toBe(false);
        });

        it('insertLedgers preserves the first canonical hash and marks a conflicting hash as a fork', async () => {
            await ledgers.insertLedgers(h.db, [
                { ledgerIndex: 5, closeTime: new Date('2026-01-01T00:00:01.000Z'), ledgerHash: 'H1', txnCount: 3 },
            ]);
            await ledgers.insertLedgers(h.db, [
                { ledgerIndex: 5, closeTime: new Date('2026-01-01T00:00:02.000Z'), ledgerHash: 'H2', txnCount: 4 },
            ]);
            const row = firstRow(await h.db.select().from(ledger));
            expect(row.ledgerHash).toBe('H1');
            expect(row.txnCount).toBe(3);
            expect(row.forkDetected).toBe(true);
        });

        it('insertLedgers marks an in-batch conflicting hash as a fork', async () => {
            await ledgers.insertLedgers(h.db, [
                { ledgerIndex: 5, closeTime: new Date('2026-01-01T00:00:01.000Z'), ledgerHash: 'H1', txnCount: 3 },
                { ledgerIndex: 5, closeTime: new Date('2026-01-01T00:00:02.000Z'), ledgerHash: 'H2', txnCount: 4 },
            ]);
            const row = firstRow(await h.db.select().from(ledger));
            expect(row.ledgerHash).toBe('H1');
            expect(row.forkDetected).toBe(true);
        });
    });

    describe('changelog', () => {
        it('appendValidatorStatus stores one row per change and is idempotent per changed_at', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-01-02T00:00:00.000Z');
            await changelog.appendValidatorStatus(h.db, [{ masterKey: 'V1', changedAt: t1, version: '2.0.0' }]);
            await changelog.appendValidatorStatus(h.db, [{ masterKey: 'V1', changedAt: t2, version: '2.1.0' }]);
            // Same PK, different version: first write must win (append, not overwrite).
            await changelog.appendValidatorStatus(h.db, [{ masterKey: 'V1', changedAt: t2, version: '9.9.9' }]);
            const rows = await h.db.select().from(validatorStatus).where(eq(validatorStatus.changedAt, t2));
            expect(await h.db.select().from(validatorStatus)).toHaveLength(2);
            expect(firstRow(rows).version).toBe('2.1.0');
        });

        it('appendAmendmentVotes resolves the amendment FK and is idempotent on (validator, amendment, changed_at)', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await identity.insertAmendmentIds(h.db, ['A1']);
            const row = {
                validatorMasterKey: 'V1',
                amendmentId: 'A1',
                changedAt: new Date('2026-01-01T00:00:00.000Z'),
                vote: true,
                flagLedgerIndex: 100,
            };
            await changelog.appendAmendmentVotes(h.db, [row]);
            await changelog.appendAmendmentVotes(h.db, [row]);
            const rows = await h.db.select().from(amendmentVote);
            expect(rows).toHaveLength(1);
        });

        it('appendAmendmentVotes records a flip as two rows distinguishing an observed no from yes', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await identity.insertAmendmentIds(h.db, ['A1']);
            await changelog.appendAmendmentVotes(h.db, [
                {
                    validatorMasterKey: 'V1',
                    amendmentId: 'A1',
                    changedAt: new Date('2026-01-01T00:00:00.000Z'),
                    vote: false,
                    flagLedgerIndex: 1,
                },
                {
                    validatorMasterKey: 'V1',
                    amendmentId: 'A1',
                    changedAt: new Date('2026-01-02T00:00:00.000Z'),
                    vote: true,
                    flagLedgerIndex: 2,
                },
            ]);
            const rows = await h.db.select().from(amendmentVote).orderBy(amendmentVote.changedAt);
            expect(rows.map((r) => r.vote)).toEqual([false, true]);
        });

        it('appendAmendmentStatus records enabled and supported as changelog rows', async () => {
            await identity.insertAmendmentIds(h.db, ['A1']);
            await changelog.appendAmendmentStatus(h.db, [
                {
                    amendmentId: 'A1',
                    changedAt: new Date('2026-01-01T00:00:00.000Z'),
                    enabled: false,
                    supported: true,
                },
                {
                    amendmentId: 'A1',
                    changedAt: new Date('2026-01-02T00:00:00.000Z'),
                    enabled: true,
                    supported: true,
                },
            ]);
            const rows = await h.db.select().from(amendmentStatus).orderBy(amendmentStatus.changedAt);
            expect(rows.map((row) => row.enabled)).toEqual([false, true]);
            expect(rows.map((row) => row.supported)).toEqual([true, true]);
        });

        it('appendAmendmentVotes rejects a vote for a missing amendment', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await expectRejectsWithCode(
                changelog.appendAmendmentVotes(h.db, [
                    {
                        validatorMasterKey: 'V1',
                        amendmentId: 'GHOST',
                        changedAt: new Date(),
                        vote: false,
                        flagLedgerIndex: 1,
                    },
                ]),
                '23503', // foreign_key_violation
            );
        });

        it('appendManifests stores a revocation manifest with a null signing key', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await changelog.appendManifests(h.db, [
                { masterKey: 'V1', seq: 4294967295, observedAt: new Date(), signingKey: null, revoked: true },
            ]);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).signingKey).toBeNull();
            expect(firstRow(rows).revoked).toBe(true);
        });

        it('appendManifests is idempotent on (master_key, seq) and keeps the first row', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await changelog.appendManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: new Date(), signingKey: 'SK', revoked: false },
            ]);
            // Same PK, different signing key: first write must win.
            await changelog.appendManifests(h.db, [
                { masterKey: 'V1', seq: 1, observedAt: new Date(), signingKey: 'SK2', revoked: false },
            ]);
            const rows = await h.db.select().from(manifest);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).signingKey).toBe('SK');
        });

        it('appendNodeGeo stores one row per placement change and dedupes on (node, changed_at)', async () => {
            await identity.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: new Date() }]);
            const t1 = new Date('2026-01-01T00:00:00.000Z');
            const t2 = new Date('2026-02-01T00:00:00.000Z');
            await changelog.appendNodeGeo(h.db, [
                {
                    nodePublicKey: 'N1',
                    changedAt: t1,
                    lat: 1,
                    lon: 2,
                    country: 'US',
                    countryCode: 'US',
                    region: 'Oregon',
                    regionCode: 'OR',
                },
            ]);
            await changelog.appendNodeGeo(h.db, [{ nodePublicKey: 'N1', changedAt: t1, lat: 1, lon: 2 }]); // dup changed_at
            await changelog.appendNodeGeo(h.db, [
                { nodePublicKey: 'N1', changedAt: t2, lat: 9, lon: 9, country: 'DE' },
            ]);
            const rows = await h.db.select().from(nodeGeo).orderBy(nodeGeo.changedAt);
            expect(rows).toHaveLength(2);
            const [first, second] = rows;
            if (first === undefined || second === undefined) {
                throw new Error('expected two node_geo rows');
            }
            expect(first.regionCode).toBe('OR');
            expect(second.country).toBe('DE');
        });
    });

    describe('nodes', () => {
        it('insertNodeStatus is idempotent on (node_public_key, observed_at) and keeps the first row', async () => {
            await identity.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: new Date() }]);
            const at = new Date('2026-03-01T00:00:00.000Z');
            await nodes.insertNodeStatus(h.db, [{ nodePublicKey: 'N1', observedAt: at, serverState: 'full' }]);
            // Same PK, different state: first write must win.
            await nodes.insertNodeStatus(h.db, [{ nodePublicKey: 'N1', observedAt: at, serverState: 'proposing' }]);
            const rows = await h.db.select().from(nodeStatus);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).serverState).toBe('full');
        });

        it('insertNodeProbe stores one row per probe', async () => {
            await identity.insertNodeIdentities(h.db, [{ publicKey: 'N1', firstSeen: new Date() }]);
            await nodes.insertNodeProbe(h.db, [
                { nodePublicKey: 'N1', observedAt: new Date('2026-03-01T00:00:01.000Z'), rttMs: 12, result: 'success' },
                { nodePublicKey: 'N1', observedAt: new Date('2026-03-01T00:00:02.000Z'), rttMs: 15, result: 'success' },
            ]);
            const rows = await h.db.select().from(nodeProbe);
            expect(rows).toHaveLength(2);
        });
    });

    describe('unl', () => {
        it('insertUnlSnapshot inserts list + entries and is idempotent', async () => {
            await identity.insertValidatorIdentities(h.db, [
                { masterKey: 'V1', firstSeen: new Date() },
                { masterKey: 'V2', firstSeen: new Date() },
            ]);
            await identity.upsertPublishers(h.db, [{ publisherId: 'P1', uri: 'u', name: 'n' }]);
            const list = { publisherId: 'P1', listSequence: 1, acceptedAt: new Date() };
            const entries = [
                { publisherId: 'P1', listSequence: 1, validatorMasterKey: 'V1' },
                { publisherId: 'P1', listSequence: 1, validatorMasterKey: 'V2' },
            ];
            await unl.insertUnlSnapshot(h.db, list, entries);
            await unl.insertUnlSnapshot(h.db, list, entries);
            expect(await h.db.select().from(unlList)).toHaveLength(1);
            expect(await h.db.select().from(unlListEntry)).toHaveLength(2);
        });

        it('insertUnlSnapshot writes the list row even with no entries', async () => {
            await identity.upsertPublishers(h.db, [{ publisherId: 'P1', uri: 'u', name: 'n' }]);
            await unl.insertUnlSnapshot(h.db, { publisherId: 'P1', listSequence: 7, acceptedAt: new Date() }, []);
            expect(await h.db.select().from(unlList)).toHaveLength(1);
            expect(await h.db.select().from(unlListEntry)).toHaveLength(0);
        });

        it('closeNegativeUnl closes the validator open interval', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await unl.openNegativeUnl(h.db, [
                { validatorMasterKey: 'V1', disabledFromIndex: 100, disabledFromTime: new Date() },
            ]);
            await unl.closeNegativeUnl(h.db, {
                validatorMasterKey: 'V1',
                disabledToIndex: 200,
                disabledToTime: new Date(),
            });
            const rows = await h.db.select().from(negativeUnl);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).disabledToIndex).toBe(200);
        });

        it('openNegativeUnl is idempotent on exact replay but rejects a second open interval', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            const open = { validatorMasterKey: 'V1', disabledFromIndex: 100, disabledFromTime: new Date() };
            await unl.openNegativeUnl(h.db, [open]);
            await unl.openNegativeUnl(h.db, [open]); // exact replay -> no-op
            expect(await h.db.select().from(negativeUnl)).toHaveLength(1);
            await expectRejectsWithCode(
                unl.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 200 }]),
                '23505', // unique_violation (negative_unl_one_open)
            );
        });

        it('closeNegativeUnl touches only the open interval when a closed one already exists', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await unl.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 100 }]);
            await unl.closeNegativeUnl(h.db, {
                validatorMasterKey: 'V1',
                disabledToIndex: 200,
                disabledToTime: new Date(),
            });
            await unl.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 300 }]);
            await unl.closeNegativeUnl(h.db, {
                validatorMasterKey: 'V1',
                disabledToIndex: 400,
                disabledToTime: new Date(),
            });
            const rows = await h.db.select().from(negativeUnl).orderBy(negativeUnl.disabledFromIndex);
            expect(rows.map((r) => [r.disabledFromIndex, r.disabledToIndex])).toEqual([
                [100, 200],
                [300, 400],
            ]);
        });

        it('closeNegativeUnl rejects a backwards close (disabled_to < disabled_from)', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await unl.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 300 }]);
            await expectRejectsWithCode(
                unl.closeNegativeUnl(h.db, {
                    validatorMasterKey: 'V1',
                    disabledToIndex: 200,
                    disabledToTime: new Date(),
                }),
                '23514', // check_violation (negative_unl_interval_order)
            );
        });

        it('closeNegativeUnl rejects a close when no interval is open', async () => {
            await identity.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
            await expect(
                unl.closeNegativeUnl(h.db, {
                    validatorMasterKey: 'V1',
                    disabledToIndex: 200,
                    disabledToTime: new Date(),
                }),
            ).rejects.toThrow('No open NegativeUNL interval for validator V1');
        });
    });

    describe('ops', () => {
        it('startCrawl returns an id and finishCrawl closes the run', async () => {
            const crawlId = await ops.startCrawl(h.db, new Date('2026-04-01T00:00:00.000Z'));
            expect(typeof crawlId).toBe('number');
            await ops.finishCrawl(h.db, crawlId, {
                finishedAt: new Date('2026-04-01T00:02:00.000Z'),
                nodesDiscovered: 42,
                result: 'success',
            });
            const rows = await h.db.select().from(crawlRun);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).nodesDiscovered).toBe(42);
            expect(firstRow(rows).result).toBe('success');
            expect(firstRow(rows).finishedAt).not.toBeNull();
        });

        it('insertObserverStatus appends a heartbeat sample', async () => {
            await ops.insertObserverStatus(h.db, [
                { observedAt: new Date('2026-04-01T00:00:00.000Z'), connectedNodes: 7, version: '1.0.0' },
            ]);
            const rows = await h.db.select().from(observerStatus);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).connectedNodes).toBe(7);
        });

        it('insertCollectorEvents appends diagnostic rows', async () => {
            await ops.insertCollectorEvents(h.db, [
                { observedAt: new Date(), kind: 'ws_reconnect', subject: 'validations', reason: 'timeout' },
            ]);
            const rows = await h.db.select().from(collectorEvent);
            expect(rows).toHaveLength(1);
            expect(firstRow(rows).kind).toBe('ws_reconnect');
        });
    });
});
