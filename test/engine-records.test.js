import test from 'node:test';
import assert from 'node:assert/strict';
import { createRecord, mutateRecord, patchRecord, tombstoneRecord } from '../packages/engine/dist/index.js';
import { engineScenarios, memoryHost, MemoryEngineStore, recordScenarios, runScenario } from '../packages/testing/dist/index.js';

for (const scenario of [...engineScenarios, ...recordScenarios])
  test('memory engine / ' + scenario.name, { timeout: 10_000 }, () => runScenario(memoryHost, scenario));

const definition = {
  slug: 'entries', version: 1, filterable: ['tag'], sortable: ['tag'], unique: [{ name: 'tag', paths: ['tag'] }],
  schema: { $schema: 'https://json-schema.org/draft/2020-12/schema', type: 'object', additionalProperties: false,
    properties: { label: { type: 'string' }, tag: { type: ['string', 'null'] } }, required: ['label'] }
};
function fixture() {
  const clock = memoryHost.clock(), store = new MemoryEngineStore(clock, definition), target = store.collection;
  const run = async (fn, mode = 'write') => store.transaction(await store.admit(mode), fn);
  const send = async (request, operation = mutateRecord) =>
    (await run(tx => operation(tx, target, JSON.stringify(request)))).committed();
  const create = (key, tag) => send({ idempotencyKey: key, data: { label: key, tag } }, createRecord);
  return { clock, store, target, run, send, create };
}

test('tuple replacement releases only the previous tuple, and tombstone retains the last one', async () => {
  const { send, create, run, target } = fixture();
  const { ref: { id } } = await create('first', 'e\u0301');
  await assert.rejects(create('retry', 'é'), { code: 'UNIQUE_CONFLICT' });
  await send({ idempotencyKey: 'move', id, expectedRevision: 1, set: { tag: 'next' }, unset: [] }, patchRecord);
  const second = await create('retry', 'é');
  await assert.rejects(send({ idempotencyKey: 'collision', id, expectedRevision: 2, set: { tag: 'é' }, unset: [] }, patchRecord),
    { code: 'UNIQUE_CONFLICT' });
  const row = await run(tx => tx.record({ ...target, id }), 'read');
  assert.equal(row.revision, 2);
  assert.equal(JSON.parse(row.canonicalData).tag, 'next');
  await send({ idempotencyKey: 'delete', id, expectedRevision: 2 }, tombstoneRecord);
  await assert.rejects(create('keep', 'next'), { code: 'KEY_RESERVED' });
  assert.equal((await run(tx => tx.record({ ...target, id: second.ref.id }), 'read')).revision, 1);
});

test('typed reads separate missing and null and bind cursors to the sort and operation', async () => {
  const { run, target, create, send } = fixture();
  const absent = await create('unset', 'old');
  await send({ idempotencyKey: 'unset', id: absent.ref.id, expectedRevision: 1, set: {}, unset: ['tag'] }, patchRecord);
  const explicit = await create('null', null);
  await create('present', 'one');
  const query = { ...target, predicates: [], limit: 1, sort: { field: 'tag', direction: 'asc' } };
  const page = await run(tx => tx.query(query), 'read');
  assert.equal(page.records[0].ref.id, absent.ref.id);
  const cursor = page.nextCursor;
  const next = await run(tx => tx.query({ ...query, cursor }), 'read');
  assert.equal(next.records[0].ref.id, explicit.ref.id);
  assert.equal(await run(tx => tx.count({ ...target, predicates: [{ field: 'tag', kind: 'null', operator: 'isNull' }] })), 1);
  await assert.rejects(run(tx => tx.query({ ...query, sort: undefined, cursor })), { code: 'CURSOR_INVALID' });
  await assert.rejects(run(tx => tx.events({ ...target, cursor, limit: 1 })), { code: 'CURSOR_INVALID' });
});

test('replay ignores the active schema but binds an explicit precondition', async () => {
  const { send, target, run } = fixture();
  const command = { operation: 'create', idempotencyKey: 'schema', expectedSchemaVersion: 1, data: { label: 'one' } };
  const first = await send(command);
  await run(tx => tx.define({ ...target, expectedVersion: 1, definition: { ...definition, version: 2 } }));
  assert.deepEqual(await send(command), { ...first, replayed: true });
  await assert.rejects(send({ ...command, expectedSchemaVersion: undefined }), { code: 'IDEMPOTENCY_MISMATCH' });
  await assert.rejects(send({ ...command, idempotencyKey: 'new' }), { code: 'SCHEMA_CONFLICT' });
});

test('denied scopes precede parsing and receipt access, and expiry poisons a staged transaction', async () => {
  const { store, clock, target, create, run } = fixture();
  await create('saved', 'one');
  const scope = await store.admit('write');
  const readOnly = { ...scope, scopes: scope.scopes.filter(item => item.capability === 'records:read') };
  for (const text of ['bad JSON', '{"operation":"create","idempotencyKey":"saved","data":{}}'])
    await assert.rejects(store.transaction(readOnly, tx => mutateRecord(tx, target, text)), { code: 'FORBIDDEN' });
  await assert.rejects(run(tx => createRecord(tx, { ...target, spaceId: 'other' }, 'bad')), { code: 'FORBIDDEN' });
  let held;
  await assert.rejects(store.transaction(scope, async tx => {
    held = await createRecord(tx, target, '{"idempotencyKey":"retry","data":{"label":"two"}}');
    await clock.advance(scope.deadline - clock.now());
  }), { code: 'RATE_LIMITED' });
  assert.throws(() => held.committed(), { code: 'RECEIPT_PENDING' });
  assert.equal((await create('retry', 'two')).replayed, false);
});

test('incomplete writes, swallowed failures and leaked transactions cannot commit', async () => {
  const { target, run, create } = fixture();
  const key = { operation: 'create', idempotencyKey: 'partial' };
  await assert.rejects(run(tx => tx.receipt(key, target)), { code: 'INVALID_ARGUMENT' });
  let leaked;
  await assert.rejects(run(async tx => {
    leaked = tx;
    await createRecord(tx, target, '{"idempotencyKey":"partial","data":{"label":"first"}}');
    await assert.rejects(tx.record({ ...target, spaceId: 'other', id: 'hidden' }), { code: 'FORBIDDEN' });
  }), { code: 'FORBIDDEN' });
  await assert.rejects(leaked.count({ ...target, predicates: [] }), { code: 'INVALID_ARGUMENT' });
  assert.equal((await create('partial', 'first')).replayed, false);
});

test('a mixed-scope retry checks the original grant before any payload or mismatch disclosure', async () => {
  const { target, run } = fixture();
  await assert.rejects(run(tx => mutateRecord({
    scope: tx.scope,
    policy: tx.policy,
    async receipt() { return { state: 'replay', collectionId: 'hidden', requestDigest: 'different' }; }
  }, target, '{"operation":"create","idempotencyKey":"same","data":{"label":"\\ud800"}}')), { code: 'FORBIDDEN' });
});
