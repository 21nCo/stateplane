import { strict as assert } from 'node:assert';
import { createRecord, mutateRecord, patchRecord, replaceRecord, replayRecord, tombstoneRecord,
  type EngineTx, type Receipt, type ReceiptHandle } from '@stateplane/engine';
import type { ConformanceScenario, EngineFixture } from '../conformance.js';

type Command = Record<string, unknown>;
const create = (key: string, label = 'first'): Command => ({ operation: 'create', idempotencyKey: key, data: { label } });
const patch = (id: string, key: string, expectedRevision = 1, label = 'updated'): Command =>
  ({ operation: 'patch', id, idempotencyKey: key, expectedRevision, set: { label }, unset: [] });
const remove = (id: string, expectedRevision: number): Command =>
  ({ operation: 'delete', id, idempotencyKey: 'remove', expectedRevision });

async function write(f: EngineFixture, command: Command, operation = mutateRecord): Promise<Receipt> {
  const scope = await f.admit(operation === replayRecord ? 'replay' : 'write');
  const result = await f.store.transaction(scope, async tx => {
    const handle = await operation(tx, f.collection, JSON.stringify(command));
    assert.throws(() => handle.committed(), { code: 'RECEIPT_PENDING' });
    return handle;
  });
  return result.committed();
}
async function read<T>(f: EngineFixture, run: (tx: EngineTx) => Promise<T>) {
  return f.store.transaction(await f.admit('read'), run);
}
const events = (f: EngineFixture) => read(f, tx => tx.events({ ...f.collection, limit: 100 }));
const record = (f: EngineFixture, id: string) => read(f, tx => tx.record({ ...f.collection, id }));
const count = (f: EngineFixture) => read(f, tx => tx.count({ ...f.collection, predicates: [] }));

/** Run alongside engineScenarios, once per isolated host fixture. */
export const recordScenarios: readonly ConformanceScenario[] = [
  {
    name: 'a non-object create or replace payload fails before replay fingerprint comparison',
    async run(f) {
      const initial = create('initial');
      const { ref: { id } } = await write(f, initial);
      const replacement = { ...create('replace'), operation: 'replace', id, expectedRevision: 1 };
      await write(f, replacement);
      for (const command of [initial, replacement]) {
        for (const data of [null, [], 'text', 1, false])
          await assert.rejects(write(f, { ...command, data }), { code: 'SCHEMA_INVALID' });
        await assert.rejects(write(f, { ...command, data: {} }), { code: 'IDEMPOTENCY_MISMATCH' });
        assert.equal((await write(f, command)).replayed, true);
      }
    }
  },
  {
    name: 'normalized external identity replays and never aliases the generated namespace',
    async run(f) {
      const command = { ...create('first'), externalKey: '\u0085e\u0301 ' };
      const saved = await write(f, command, createRecord);
      assert.deepEqual(await write(f, { ...command, externalKey: 'é' }), { ...saved, replayed: true });
      await assert.rejects(write(f, { ...command, idempotencyKey: 'duplicate', externalKey: 'é' }), { code: 'UNIQUE_CONFLICT' });
      const generated = await write(f, create('generated'));
      const other = await write(f, { ...create('other'), externalKey: generated.ref.id });
      await read(f, async tx => {
        const lookup = (mode: 'generated' | 'external', normalizedKey: string) =>
          tx.byKey({ ...f.collection, mode, normalizedKey });
        assert.equal((await lookup('external', ' é '))?.ref.id, saved.ref.id);
        assert.equal((await lookup('generated', generated.ref.id))?.ref.id, generated.ref.id);
        assert.equal((await lookup('external', generated.ref.id))?.ref.id, other.ref.id);
        assert.equal(await lookup('generated', saved.ref.id), null);
      });
    }
  },
  {
    name: 'full patch images, replacement and no-op writes advance once and keep the original receipts',
    async run(f) {
      const saved = await write(f, create('start'));
      const id = saved.ref.id, edit = patch(id, 'edit');
      const updated = await write(f, edit, patchRecord);
      assert.equal(updated.beforeRevision, 1);
      assert.equal(updated.revision, 2);
      assert.equal((await record(f, id))?.canonicalData, '{"label":"updated"}');
      await write(f, { ...edit, set: {}, expectedRevision: 2, idempotencyKey: 'no-op' });
      const replaced = await write(f, { id, expectedRevision: 3, idempotencyKey: 'replace', data: { label: 'final' } }, replaceRecord);
      assert.equal(replaced.revision, 4);
      assert.deepEqual(await write(f, edit, replayRecord), { ...updated, replayed: true });
      assert.equal((await record(f, id))?.canonicalData, '{"label":"final"}');
      assert.deepEqual((await events(f)).events.map(e => [e.operation, e.revision]),
        [['create', 1], ['patch', 2], ['patch', 3], ['replace', 4]]);
    }
  },
  {
    name: 'shape, payload, fingerprint, schema and revision checks have distinct failure precedence',
    async run(f) {
      const saved = await write(f, create('start')), id = saved.ref.id, edit = patch(id, 'edit');
      await write(f, edit);
      for (const change of [{ id: '' }, { expectedRevision: 0 }, { data: {} }, { externalKey: 'bad' },
        { unset: ['label'] }, { unset: ['other', 'other'] }, { set: [] }])
        await assert.rejects(write(f, { ...edit, ...change }), { code: 'INVALID_ARGUMENT' });
      await assert.rejects(write(f, { ...edit, set: { label: '\ud800' } }), { code: 'SCHEMA_INVALID' });
      for (const change of [{ id: 'absent' }, { expectedSchemaVersion: 1 }, { expectedRevision: 2 }, { set: { label: null } }])
        await assert.rejects(write(f, { ...edit, ...change }), { code: 'IDEMPOTENCY_MISMATCH' });
      await assert.rejects(write(f, { ...edit, idempotencyKey: 'stale', expectedSchemaVersion: 2 }), { code: 'SCHEMA_CONFLICT' });
      await assert.rejects(write(f, patch(id, 'stale')), { code: 'REVISION_CONFLICT', currentRevision: 2 });
      for (const unset of [['label'], ['not-declared']])
        await assert.rejects(write(f, { ...patch(id, 'retry', 2), set: {}, unset }), { code: 'INVALID_ARGUMENT' });
      await assert.rejects(write(f, { ...patch(id, 'retry', 2), set: { label: null } }), { code: 'SCHEMA_INVALID' });
      assert.equal((await write(f, patch(id, 'retry', 2))).revision, 3);
      assert.equal((await events(f)).events.length, 3);
    }
  },
  {
    name: 'tombstone hides all live reads, keeps reservations and permits exact historical retries',
    async run(f) {
      const command = { ...create('initial'), externalKey: 'item' };
      const saved = await write(f, command), id = saved.ref.id;
      const deletion = remove(id, 1), deleted = await write(f, deletion, tombstoneRecord);
      assert.equal(deleted.revision, 2);
      assert.equal(deleted.beforeRevision, 1);
      assert.equal(await record(f, id), null);
      assert.equal(await count(f), 0);
      await read(f, async tx => {
        const filter = { ...f.collection, predicates: [] };
        assert.equal(await tx.byKey({ ...f.collection, mode: 'external', normalizedKey: 'item' }), null);
        assert.equal(await tx.exists(filter), false);
        assert.deepEqual((await tx.query({ ...filter, limit: 1 })).records, []);
      });
      await assert.rejects(write(f, patch(id, 'missing', 2)), { code: 'NOT_FOUND' });
      await assert.rejects(write(f, { ...command, idempotencyKey: 'reuse' }), { code: 'KEY_RESERVED' });
      assert.deepEqual(await write(f, deletion), { ...deleted, replayed: true });
      assert.deepEqual(await write(f, command), { ...saved, replayed: true });
      assert.deepEqual((await events(f)).events.map(e => e.operation), ['create', 'delete']);
    }
  },
  {
    name: 'rollback permanently seals saved and replay handles, and committed snapshots are detached',
    async run(f) {
      const command = create('detached'), first = await write(f, command);
      const expected = structuredClone(first);
      first.ref.id = 'modified';
      first.projection.generation++;
      const handles: ReceiptHandle[] = [];
      const abort = new Error('rollback');
      await assert.rejects(f.store.transaction(await f.admit('write'), async tx => {
        handles.push(await mutateRecord(tx, f.collection, JSON.stringify(command)));
        handles.push(await mutateRecord(tx, f.collection, JSON.stringify(remove(expected.ref.id, 1))));
        throw abort;
      }), error => error === abort);
      for (const handle of handles) assert.throws(() => handle.committed(), { code: 'RECEIPT_PENDING' });
      assert.deepEqual(await write(f, command), { ...expected, replayed: true });
      assert.equal(await count(f), 1);
      assert.equal((await write(f, remove(expected.ref.id, 1))).replayed, false);
    }
  },
  {
    name: 'replay-only miss precedes invalid payload and consumes no identity',
    async run(f) {
      await assert.rejects(write(f, { ...create('miss'), data: { label: '\ud800' } }, replayRecord), { code: 'SPACE_UNAVAILABLE' });
      assert.equal((await write(f, create('miss'))).replayed, false);
      assert.equal((await events(f)).events.length, 1);
    }
  },
  {
    name: 'receipt retention is measured from commit and expiry admits a new write',
    async run(f, clock) {
      const command = create('same');
      const first = await write(f, command);
      const remaining = Date.parse(first.expiresAt) - clock.now();
      assert.ok(remaining > 0);
      await clock.advance(remaining);
      const fresh = await write(f, command);
      assert.equal(fresh.replayed, false);
      assert.notEqual(fresh.ref.id, first.ref.id);
      assert.equal(await count(f), 2);
    }
  },
  {
    name: 'a joined retry shares a staged mutation and releases independent snapshots after commit',
    async run(f) {
      const command = JSON.stringify(create('joined'));
      const [first, replay] = await f.store.transaction(await f.admit('write'), async tx => {
        const a = await mutateRecord(tx, f.collection, command);
        const b = await mutateRecord(tx, f.collection, command);
        assert.throws(() => b.committed(), { code: 'RECEIPT_PENDING' });
        return [a, b];
      });
      const changed = first.committed();
      changed.ref.id = 'overwritten';
      assert.notEqual(first.committed().ref.id, changed.ref.id);
      assert.deepEqual(replay.committed(), { ...first.committed(), replayed: true });
      assert.equal((await events(f)).events.length, 1);
    }
  },
  {
    name: 'read admission cannot disclose receipts and abort rolls back staged facts',
    async run(f) {
      const command = create('saved');
      const saved = await write(f, command);
      await assert.rejects(read(f, tx => mutateRecord(tx, f.collection, JSON.stringify(command))), { code: 'FORBIDDEN' });
      const controller = new AbortController();
      const scope = { ...await f.admit('write'), signal: controller.signal };
      const edit = patch(saved.ref.id, 'aborted');
      let staged: ReceiptHandle | undefined;
      await assert.rejects(f.store.transaction(scope, async tx => {
        staged = await mutateRecord(tx, f.collection, JSON.stringify(edit));
        controller.abort();
      }));
      assert.ok(staged);
      assert.throws(() => staged!.committed(), { code: 'RECEIPT_PENDING' });
      assert.equal((await record(f, saved.ref.id))?.revision, 1);
      assert.equal((await write(f, edit)).replayed, false);
    }
  },
  {
    name: 'concurrent retries commit once and competing patches have one revision winner',
    async run(f) {
      const command = create('race');
      const pair = await Promise.allSettled([write(f, command), write(f, command)]);
      const saved = pair.filter(result => result.status === 'fulfilled').map(result => result.value);
      assert.equal(saved.filter(receipt => !receipt.replayed).length, 1);
      for (const result of pair) {
        if (result.status === 'rejected') assert.equal(result.reason.code, 'RECEIPT_PENDING');
        else assert.equal(result.value.ref.id, saved[0].ref.id);
      }
      const id = saved[0].ref.id;
      assert.equal((await write(f, command)).ref.id, id);
      const changes = await Promise.allSettled([write(f, patch(id, 'a', 1, 'a')), write(f, patch(id, 'b', 1, 'b'))]);
      assert.equal(changes.filter(result => result.status === 'fulfilled').length, 1);
      const loser = changes.find(result => result.status === 'rejected');
      assert.equal(loser?.reason.code, 'REVISION_CONFLICT');
      assert.deepEqual((await events(f)).events.map(e => e.revision), [1, 2]);
    }
  }
];
