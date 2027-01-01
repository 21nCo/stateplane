import test from 'node:test';
import assert from 'node:assert/strict';
import ts from 'typescript';
import { createRecord, mutateRecord } from '../packages/engine/dist/index.js';
import { conformanceScenarios, memoryHost, MemoryEngineStore, runScenario } from '../packages/testing/dist/index.js';

for (const scenario of conformanceScenarios)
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

test('replay ignores the active schema but binds an explicit precondition', async () => {
  const { send, target, run } = fixture();
  const command = { operation: 'create', idempotencyKey: 'schema', expectedSchemaVersion: 1, data: { label: 'one' } };
  const first = await send(command);
  await run(tx => tx.define({ ...target, expectedVersion: 1, definition: { ...definition, version: 2 } }));
  assert.deepEqual(await send(command), { ...first, replayed: true });
  await assert.rejects(send({ ...command, expectedSchemaVersion: undefined }), { code: 'IDEMPOTENCY_MISMATCH' });
  await assert.rejects(send({ ...command, idempotencyKey: 'new' }), { code: 'SCHEMA_CONFLICT' });
});

test('expiry at the deadline poisons a staged transaction', async () => {
  const { store, clock, target, create } = fixture();
  const scope = await store.admit('write');
  let held;
  await assert.rejects(store.transaction(scope, async tx => {
    held = await createRecord(tx, target, '{"idempotencyKey":"retry","data":{"label":"two"}}');
    await clock.advance(scope.deadline - clock.now());
  }), { code: 'RATE_LIMITED' });
  assert.throws(() => held.committed(), { code: 'RECEIPT_PENDING' });
  assert.equal((await create('retry', 'two')).replayed, false);
});

test('an aborted waiter leaves the queue at once and keeps the order of the others', { timeout: 10_000 }, async () => {
  const { store, target, create } = fixture();
  const controller = new AbortController(), order = [];
  let open;
  const held = store.transaction(await store.admit('write'), () => new Promise(resolve => { open = resolve; }));
  const waiting = store.transaction({ ...await store.admit('write'), signal: controller.signal }, async () => order.push('aborted'));
  const later = store.transaction(await store.admit('write'), async tx => {
    order.push('later');
    return tx.count({ ...target, predicates: [] });
  });
  controller.abort();
  await assert.rejects(waiting, { code: 'RATE_LIMITED' });
  assert.deepEqual(order, []);
  open();
  await held;
  assert.equal(await later, 0);
  assert.deepEqual(order, ['later']);
  assert.equal((await create('after', 'x')).replayed, false);
});

test('a definition for another collection is unsupported before its version is compared', async () => {
  const { run, target } = fixture();
  const define = (expectedVersion, change) =>
    run(tx => tx.define({ ...target, expectedVersion, definition: { ...definition, version: 2, ...change } }));
  for (const version of [1, 7]) await assert.rejects(define(version, { slug: 'renamed' }), { code: 'SCHEMA_UNSUPPORTED' });
  await assert.rejects(define(null), { code: 'SCHEMA_UNSUPPORTED' });
  await assert.rejects(define(7), { code: 'SCHEMA_CONFLICT' });
  for (const version of [0, -1, 1.5]) await assert.rejects(define(version), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(define(1, { unique: [] }), { code: 'SCHEMA_BREAKING' });
  const many = Array.from({ length: 16 }, (_, i) => 'extra' + i);
  const wide = { filterable: ['tag', ...many], schema: { ...definition.schema, properties:
    { ...definition.schema.properties, ...Object.fromEntries(many.map(name => [name, { type: 'string' }])) } } };
  await assert.rejects(define(7, wide), { code: 'SCHEMA_CONFLICT' });
  await assert.rejects(define(1, { ...wide, unique: [] }), { code: 'SCHEMA_BREAKING' });
  await assert.rejects(define(1, wide), { code: 'SCHEMA_UNSUPPORTED' });
  assert.equal((await define(1)).definition.version, 2);
});

test('an event reader resumes after a long pause and after a schema revision', async () => {
  const { run, target, clock, create } = fixture();
  const poll = cursor => run(tx => tx.events({ ...target, limit: 10, ...(cursor && { cursor }) }), 'read');
  await create('first', 'one');
  const { nextCursor } = await poll();
  await clock.advance(24 * 3_600_000);
  await run(tx => tx.define({ ...target, expectedVersion: 1, definition: { ...definition, version: 2 } }));
  const second = await create('second', 'two');
  assert.deepEqual((await poll(nextCursor)).events.map(event => event.recordId), [second.ref.id]);
});

test('the write grant opens the preimage of a change and no other read of a record', async () => {
  const { store, target, create } = fixture();
  const { ref: { id } } = await create('saved', 'one');
  const scope = await store.admit('write');
  const writer = { ...scope, scopes: scope.scopes.filter(item => item.capability === 'records:write') };
  await assert.rejects(store.transaction(writer, tx => tx.record({ ...target, id })), { code: 'FORBIDDEN' });
  const handle = await store.transaction(writer, tx => mutateRecord(tx, target,
    JSON.stringify({ operation: 'patch', idempotencyKey: 'edit', id, expectedRevision: 1, set: { tag: 'two' }, unset: [] })));
  assert.equal(handle.committed().revision, 2);
});

test('deleting a link names the link alone', () => {
  const file = new URL('link-change.ts', import.meta.url).pathname;
  const text = `import type { LinkChange, LinkRef } from '../packages/engine/dist/index.js';
    export const remove = (link: LinkRef): LinkChange => ({ ...link, operation: 'delete' });`;
  const options = { strict: true, noEmit: true, skipLibCheck: true, types: [], target: ts.ScriptTarget.ES2022,
    module: ts.ModuleKind.NodeNext, moduleResolution: ts.ModuleResolutionKind.NodeNext };
  const host = ts.createCompilerHost(options), { getSourceFile, fileExists, readFile } = host;
  host.fileExists = name => name === file || fileExists(name);
  host.readFile = name => name === file ? text : readFile(name);
  host.getSourceFile = (name, version) => name === file ? ts.createSourceFile(name, text, version) : getSourceFile(name, version);
  const errors = ts.getPreEmitDiagnostics(ts.createProgram([file], options, host));
  assert.deepEqual(errors.map(error => ts.flattenDiagnosticMessageText(error.messageText, ' ')), []);
});

// A store that leaves out one rule must fail the scenarios, or passing them proves nothing.
const broken = {
  'ignores the granted scopes': {
    store: (inner, fixture) => ({ transaction: async (scope, run) =>
      inner.transaction({ ...scope, scopes: (await fixture.admit(scope.mode)).scopes }, run) }),
    fails: ['every operation needs its own grant and discloses nothing without it']
  },
  'checks no grant for a projection': {
    store: changes(() => ({ projection: async () => ({ revision: 1, generation: 1, state: 'pending', failureCode: null }) })),
    fails: ['every operation needs its own grant and discloses nothing without it']
  },
  'checks no grant for an endpoint': {
    store: changes(() => ({ endpoints: async refs => refs.map(ref => ({ ...ref, revision: 1 })) })),
    fails: ['every operation needs its own grant and discloses nothing without it']
  },
  'stamps receipts when the transaction starts': {
    clock(clock) {
      let started;
      return { now: () => started ?? clock.now(), advance: ms => clock.advance(ms),
        start() { started = clock.now(); }, end() { started = undefined; } };
    },
    store: (inner, fixture, clock) => ({ async transaction(scope, run) {
      clock.start();
      try { return await inner.transaction(scope, run); } finally { clock.end(); }
    } }),
    fails: ['receipt retention is measured from commit and expiry admits a new write']
  },
  'ignores predicates and sorting': {
    store: reads(({ sort: _sort, ...query }) => ({ ...query, predicates: [] })),
    fails: ['page, count and exists apply the same typed filters to the current values',
      'an undeclared field or another kind is a schema conflict, a malformed value an invalid argument',
      'sorted pages order missing, null and typed values, break ties by ID and end without a cursor',
      'a page cursor continues the same query in any property order and no other query']
  },
  'ignores sorting alone': {
    store: reads(({ sort: _sort, ...query }) => query),
    fails: ['sorted pages order missing, null and typed values, break ties by ID and end without a cursor']
  },
  'returns one row more than asked for': {
    store: reads(query => query.limit === 4 ? { ...query, limit: 5 } : query),
    fails: ['sorted pages order missing, null and typed values, break ties by ID and end without a cursor']
  },
  'ignores the byte limit of a page': {
    store: changes(tx => ({ async query(query) {
      const page = await tx.query(query);
      if (page.nextCursor === null || page.records.length === query.limit) return page;
      const rest = await tx.query({ ...query, cursor: page.nextCursor });
      return { ...rest, records: [...page.records, ...rest.records] };
    } })),
    fails: ['a page ends before 2 MiB of canonical data and its cursor continues with the rest']
  },
  'ignores unique values': {
    define: input => ({ ...input, unique: [] }),
    fails: ['a replaced unique tuple is free again, a live holder conflicts and a deleted one keeps its tuple',
      'a unique tuple needs every field, and a taken external key is reported before a taken tuple']
  }
};
function changes(methods) {
  return inner => ({ transaction: (scope, run) => inner.transaction(scope, tx => run({ ...tx, ...methods(tx) })) });
}
function reads(change) {
  return changes(tx => ({ query: query => tx.query(change(query)), count: query => tx.count(change(query)),
    exists: query => tx.exists(change(query)) }));
}
for (const [name, { store, clock: wrap = clock => clock, define = input => input, fails }] of Object.entries(broken))
  test('the scenarios reject a store that ' + name, { timeout: 20_000 }, async () => {
    const host = { clock: memoryHost.clock, async open(time, input) {
      const clock = wrap(time); // The store's own; the scenario keeps the true one.
      const fixture = await memoryHost.open(clock, define(input));
      return store ? { ...fixture, store: store(fixture.store, fixture, clock) } : fixture;
    } };
    for (const expected of fails) {
      const scenario = conformanceScenarios.find(item => item.name === expected);
      await assert.rejects(runScenario(host, scenario), { name: 'AssertionError' }, expected);
    }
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
  const receipt = async () => ({ state: 'replay', collectionId: 'hidden', requestDigest: 'different' });
  await assert.rejects(run(tx => mutateRecord({ mutation: work => tx.mutation(inner => work({ ...inner, receipt })) }, target, '{"operation":"create","idempotencyKey":"same","data":{"label":"\\ud800"}}')), { code: 'FORBIDDEN' });
});
