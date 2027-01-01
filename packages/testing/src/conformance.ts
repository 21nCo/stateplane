import { strict as assert } from 'node:assert';
import { parseRevision, sha256Hex } from '@stateplane/contracts';
import type { AdmittedScope, CollectionDefinition, CollectionRef, EngineStore, Receipt, RecordChange } from '@stateplane/engine';

/** Hosts inject the same controlled Unix-millisecond clock into admission and storage. */
export interface ConformanceClock { now(): number; advance(milliseconds: number): Promise<void> }
export interface EngineFixture {
  store: EngineStore;
  collection: CollectionRef;
  /** Fresh admission for the same credential, including records:read, records:write and events:read. */
  admit(mode: AdmittedScope['mode']): Promise<AdmittedScope>;
  close(): Promise<void>;
}
/** A required string label, and no unique or typed indexes. */
export const labelDefinition: CollectionDefinition = {
  slug: 'entries', version: 1, unique: [], filterable: [], sortable: [],
  schema: { $schema: 'https://json-schema.org/draft/2020-12/schema', type: 'object', additionalProperties: false,
    properties: { label: { type: 'string' } }, required: ['label'] }
};
/**
 * Each open creates an isolated empty v1 records collection with the given
 * definition and every declared index ready. Supply a fresh clock per case.
 * Receipts last at least 3 seconds, and the clock may be the real one.
 * Run against the real adapter. Fixtures must not expose storage internals.
 */
export interface ConformanceHost {
  clock(): ConformanceClock;
  open(clock: ConformanceClock, definition: CollectionDefinition): Promise<EngineFixture>;
}
export interface ConformanceScenario {
  name: string;
  /** Defaults to labelDefinition. */
  definition?: CollectionDefinition;
  run(fixture: EngineFixture, clock: ConformanceClock): Promise<void>;
}

/** Async and runner-neutral, so hosts can register individual scenarios and own their timeouts. */
export async function runScenario(host: ConformanceHost, scenario: ConformanceScenario): Promise<void> {
  const clock = host.clock();
  const fixture = await host.open(clock, scenario.definition ?? labelDefinition);
  try { await scenario.run(fixture, clock); }
  finally { await fixture.close(); }
}

function create(collection: CollectionRef): RecordChange {
  return { ...collection, operation: 'create', expectedSchemaVersion: 1, normalizedExternalKey: 'entry',
    canonicalData: '{"label":"first"}', indexes: [] };
}

const rollback = new Error('intentional rollback');

/** Fixed validated inputs let these examples exercise the port before domain extraction. */
async function write(f: EngineFixture, change: RecordChange, idempotencyKey: string, abort = false): Promise<Receipt> {
  const key = { operation: change.operation, idempotencyKey };
  const requestDigest = await sha256Hex(JSON.stringify([change.collectionId, change.operation,
    change.operation === 'create' ? change.normalizedExternalKey : [change.recordId, change.expectedRevision],
    change.operation === 'delete' ? null : change.canonicalData]));
  const handle = await f.store.transaction(await f.admit('write'), async tx => {
    const prior = await tx.receipt(key, f.collection);
    if (prior.state === 'replay') {
      assert.equal(prior.requestDigest, requestDigest);
      return prior.receipt;
    }
    const { ref, revision } = await tx.compareAndSet(change);
    await tx.reserveKeys({ ref, revision, mode: 'replace', unique: [] });
    const result = await tx.appendFacts({ key, requestDigest, ref, revision });
    assert.throws(() => result.committed(), { code: 'RECEIPT_PENDING' });
    if (abort) throw rollback;
    return result;
  });
  return handle.committed();
}

/** A small executable nucleus. All observations go through fresh public transactions. */
export const engineScenarios: readonly ConformanceScenario[] = [
  {
    name: 'a second create cannot take a live external key',
    async run(f) {
      const command = create(f.collection);
      const first = await write(f, command, 'first-create');
      await assert.rejects(write(f, command, 'second-create'), { code: 'KEY_RESERVED' });
      await f.store.transaction(await f.admit('read'), async tx => {
        const row = await tx.byKey({ ...f.collection, mode: 'external', normalizedKey: 'entry' });
        assert.equal(row?.ref.id, first.ref.id);
        assert.equal(await tx.count({ ...f.collection, predicates: [] }), 1);
      });
    }
  },
  {
    name: 'stale replacement conflicts but a committed retry replays before CAS',
    async run(f) {
      const first = await write(f, create(f.collection), 'initial');
      const replace: RecordChange = { ...f.collection, operation: 'replace', recordId: first.ref.id,
        expectedRevision: parseRevision(first.revision), expectedSchemaVersion: 1,
        canonicalData: '{"label":"updated"}', indexes: [] };
      const saved = await write(f, replace, 'replace');
      assert.equal(saved.revision, 2);
      assert.equal(saved.replayed, false);
      await assert.rejects(write(f, replace, 'stale'), { code: 'REVISION_CONFLICT' });
      assert.deepEqual(await write(f, replace, 'replace'), { ...saved, replayed: true });
      const page = await f.store.transaction(await f.admit('read'), tx => tx.events({ ...f.collection, limit: 10 }));
      assert.deepEqual(page.events.map(event => event.revision), [1, 2]);
    }
  },
  {
    name: 'rollback after staging facts leaves no visible row, reservation, event or receipt',
    async run(f) {
      const command = create(f.collection);
      await assert.rejects(write(f, command, 'retry-create', true), error => error === rollback);
      await f.store.transaction(await f.admit('read'), async tx => {
        assert.equal(await tx.count({ ...f.collection, predicates: [] }), 0);
        assert.equal(await tx.byKey({ ...f.collection, mode: 'external', normalizedKey: 'entry' }), null);
        assert.deepEqual((await tx.events({ ...f.collection, limit: 10 })).events, []);
      });
      const receipt = await write(f, command, 'retry-create');
      assert.equal(receipt.replayed, false);
      assert.equal(receipt.revision, 1);
    }
  }
];
