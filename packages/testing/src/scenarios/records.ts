import { strict as assert } from 'node:assert';
import { parseRevision } from '@stateplane/contracts';
import { createRecord, mutateRecord, patchRecord, replaceRecord, replayRecord, tombstoneRecord,
  type AdmittedScope, type EngineTx, type ReceiptHandle } from '@stateplane/engine';
import type { ConformanceScenario, EngineFixture } from '../conformance.js';
import { read, write, type Command } from './support.js';

const create = (key: string, label = 'first'): Command => ({ operation: 'create', idempotencyKey: key, data: { label } });
const patch = (id: string, key: string, expectedRevision = 1, label = 'updated'): Command =>
  ({ operation: 'patch', id, idempotencyKey: key, expectedRevision, set: { label }, unset: [] });
const remove = (id: string, expectedRevision: number): Command =>
  ({ operation: 'delete', id, idempotencyKey: 'remove', expectedRevision });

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
      await assert.rejects(write(f, { ...command, idempotencyKey: 'duplicate', externalKey: 'é' }), { code: 'KEY_RESERVED' });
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
      const status = await read(f, tx => tx.projection({ ...f.collection, id }));
      assert.equal(status.revision, 2, 'the projection status follows the deletion');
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
      const plain = await write(f, create('plain'));
      const retention = Date.parse(plain.expiresAt) - Date.parse(plain.committedAt);
      const command = JSON.stringify(create('same'));
      let staged = 0;
      const first = (await f.store.transaction(await f.admit('write'), async tx => {
        const handle = await mutateRecord(tx, f.collection, command);
        await clock.advance(1_000);
        staged = clock.now();
        return handle;
      })).committed();
      assert.ok(Date.parse(first.committedAt) >= staged, 'committedAt is the time of the commit');
      assert.equal(Date.parse(first.expiresAt) - Date.parse(first.committedAt), retention);
      await clock.advance(Date.parse(first.expiresAt) - clock.now() - 1_000);
      assert.deepEqual(await write(f, create('same')), { ...first, replayed: true });
      await clock.advance(1_000);
      const fresh = await write(f, create('same'));
      assert.equal(fresh.replayed, false);
      assert.notEqual(fresh.ref.id, first.ref.id);
      assert.equal(await count(f), 3);
    }
  },
  {
    name: 'a replayed receipt that expires before the commit fails the whole transaction',
    async run(f, clock) {
      const command = create('same'), first = await write(f, command);
      await clock.advance(Date.parse(first.expiresAt) - clock.now() - 1_000);
      const handles: ReceiptHandle[] = [];
      await assert.rejects(f.store.transaction(await f.admit('write'), async tx => {
        handles.push(await mutateRecord(tx, f.collection, JSON.stringify(create('beside'))));
        handles.push(await mutateRecord(tx, f.collection, JSON.stringify(command)));
        await clock.advance(1_000);
      }), { code: 'RECEIPT_EXPIRED' });
      for (const handle of handles) assert.throws(() => handle.committed(), { code: 'RECEIPT_PENDING' });
      assert.equal(await count(f), 1);
      assert.equal((await write(f, command)).replayed, false);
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
    name: 'overlapping mutations of one transaction run in order and finish before the commit',
    async run(f) {
      const send = (tx: EngineTx, key: string) => mutateRecord(tx, f.collection, JSON.stringify(create(key)));
      const [first, replay] = await f.store.transaction(await f.admit('write'), tx =>
        Promise.all([send(tx, 'same'), send(tx, 'same')]));
      assert.equal(first.committed().replayed, false);
      assert.deepEqual(replay.committed(), { ...first.committed(), replayed: true });
      const handles: ReceiptHandle[] = [];
      await f.store.transaction(await f.admit('write'), async tx => {
        for (const key of ['left', 'running']) void send(tx, key).then(handle => handles.push(handle), () => {});
      });
      assert.deepEqual(handles.map(handle => handle.committed().revision), [1, 1]);
      assert.equal((await events(f)).events.length, 3);
    }
  },
  {
    name: 'a mutation failure that the callback catches still undoes the whole transaction',
    async run(f) {
      const saved = await write(f, create('saved'));
      const attempts: Array<[string, string]> = [
        ['not JSON', 'INVALID_ARGUMENT'],
        [JSON.stringify({ ...create('kept'), externalKey: '' }), 'INVALID_ARGUMENT'],
        [JSON.stringify(create('kept', 'changed')), 'IDEMPOTENCY_MISMATCH'],
        [JSON.stringify(create('saved', 'changed')), 'IDEMPOTENCY_MISMATCH'],
        [JSON.stringify({ ...create('bad'), data: {} }), 'SCHEMA_INVALID'],
        [JSON.stringify({ ...create('bad'), expectedSchemaVersion: 2 }), 'SCHEMA_CONFLICT'],
        [JSON.stringify(patch(saved.ref.id, 'bad', 2)), 'REVISION_CONFLICT']
      ];
      for (const [text, code] of attempts) {
        let kept: ReceiptHandle | undefined;
        await assert.rejects(f.store.transaction(await f.admit('write'), async tx => {
          kept = await mutateRecord(tx, f.collection, JSON.stringify(create('kept')));
          await assert.rejects(mutateRecord(tx, f.collection, text), { code });
        }), { code });
        assert.throws(() => kept!.committed(), { code: 'RECEIPT_PENDING' });
        assert.equal(await count(f), 1);
      }
      for (const reason of [undefined, null, false, 0, '']) {
        const outcome = await f.store.transaction(await f.admit('write'), async tx => {
          await mutateRecord(tx, f.collection, JSON.stringify(create('kept')));
          await tx.mutation(() => Promise.reject(reason)).catch(() => {});
        }).then(() => 'committed', () => 'undone');
        assert.equal(outcome, 'undone', 'rejected with ' + String(reason));
      }
      assert.equal((await events(f)).events.length, 1);
      assert.equal((await write(f, create('kept'))).replayed, false);
    }
  },
  {
    name: 'a transaction handle ends with its callback, also while an admitted mutation finishes',
    async run(f) {
      const ref = { ...f.collection, id: (await write(f, create('start'))).ref.id };
      const ended = { code: 'INVALID_ARGUMENT' }, abort = new Error('rollback');
      let leaked!: EngineTx, late = false, release!: () => void, revision: number | undefined;
      await assert.rejects(f.store.transaction(await f.admit('write'), async tx => { leaked = tx; throw abort; }), error => error === abort);
      await assert.rejects(leaked.mutation(async () => { late = true; }), ended);
      assert.equal(late, false);
      await assert.rejects(leaked.record(ref), ended);
      const gate = new Promise<void>(resolve => { release = resolve; });
      let returned!: () => void;
      const callback = new Promise<void>(resolve => { returned = resolve; });
      const done = f.store.transaction(await f.admit('write'), async tx => {
        leaked = tx;
        void tx.mutation(async inner => { await gate; revision = (await inner.record(ref))?.revision; }).catch(() => {});
        returned();
      });
      try {
        await Promise.race([callback, done]);
        await new Promise(resolve => { setTimeout(resolve, 20); });
        await assert.rejects(leaked.record(ref), ended);
      } finally { release(); }
      await done;
      assert.equal(revision, 1);
    }
  },
  {
    name: 'a mutation asked for on the ended handle undoes the admitted one that still finishes',
    async run(f) {
      let leaked!: EngineTx, release!: () => void, returned!: () => void;
      const gate = new Promise<void>(resolve => { release = resolve; });
      const callback = new Promise<void>(resolve => { returned = resolve; });
      const done = f.store.transaction(await f.admit('write'), async tx => {
        leaked = tx;
        void tx.mutation(() => gate).catch(() => {});
        void mutateRecord(tx, f.collection, JSON.stringify(create('admitted'))).catch(() => {});
        returned();
      });
      const undone = assert.rejects(done, { code: 'INVALID_ARGUMENT' });
      try {
        await Promise.race([callback, done]);
        await new Promise(resolve => { setTimeout(resolve, 20); });
        await assert.rejects(leaked.mutation(async () => {}), { code: 'INVALID_ARGUMENT' });
      } finally { release(); }
      await undone;
      assert.equal(await count(f), 0);
    }
  },
  {
    name: 'a mutation inside a mutation is refused at once and undoes the transaction',
    async run(f) {
      const ended = { code: 'INVALID_ARGUMENT' };
      let ran = false;
      await assert.rejects(f.store.transaction(await f.admit('write'), async tx => {
        await mutateRecord(tx, f.collection, JSON.stringify(create('before')));
        await tx.mutation(async inner => {
          let timer: ReturnType<typeof setTimeout> | undefined;
          const stuck = new Promise((_, reject) => {
            timer = setTimeout(() => reject(new assert.AssertionError({ message: 'waits for itself' })), 5_000);
          });
          try { await assert.rejects(Promise.race([inner.mutation(async () => { ran = true; }), stuck]), ended); }
          finally { clearTimeout(timer); }
        });
      }), ended);
      assert.equal(ran, false);
      assert.equal(await count(f), 0);
    }
  },
  {
    name: 'a callback that throws waits for its admitted mutations and keeps its own error',
    async run(f) {
      const abort = new Error('rollback'), order: string[] = [];
      let release!: () => void;
      const gate = new Promise<void>(resolve => { release = resolve; });
      const done = f.store.transaction(await f.admit('write'), async tx => {
        void tx.mutation(async inner => {
          await gate;
          await inner.policy([{ ...f.collection, capability: 'records:write' }]);
          order.push('settled');
          throw new Error('later');
        }).catch(() => {});
        throw abort;
      }).finally(() => order.push('ended'));
      const undone = assert.rejects(done, error => error === abort);
      await new Promise(resolve => { setTimeout(resolve, 20); });
      release();
      await undone;
      assert.deepEqual(order, ['settled', 'ended']);
    }
  },
  {
    name: 'the image before a change opens for the one record of a fresh receipt and never for a create',
    async run(f) {
      const ids = [(await write(f, create('one'))).ref.id, (await write(f, create('two'))).ref.id];
      const look = async (operation: 'create' | 'patch', ...wanted: string[]) =>
        f.store.transaction(await f.admit('write'), async tx => {
          await tx.receipt({ operation, idempotencyKey: 'fresh' }, f.collection);
          for (const id of wanted) seen.push((await tx.preimage({ ...f.collection, id }))?.ref.id);
          await tx.compareAndSet({ ...f.collection, operation: 'patch', recordId: ids[1], expectedRevision: parseRevision(1),
            expectedSchemaVersion: 1, canonicalData: '{"label":"other"}', indexes: [] });
          seen.push('changed');
        });
      const seen: unknown[] = [], refused = { code: 'INVALID_ARGUMENT' };
      await assert.rejects(look('create', ids[0]), refused);
      assert.deepEqual(seen, []);
      await assert.rejects(look('patch', ids[0], ids[1]), refused);
      await assert.rejects(look('patch', ids[0]), refused);
      assert.deepEqual(seen, [ids[0], ids[0]]);
    }
  },
  {
    name: 'the owner discovers the collection under any grant',
    async run(f) {
      const scope = await f.admit('read');
      const scopes = scope.scopes.filter(item => item.capability === 'events:read');
      assert.equal(scopes.length, 1);
      await f.store.transaction({ ...scope, scopes }, async tx => {
        const found = await tx.collection(f.collection);
        assert.equal(found.definition.slug, f.collection.collectionId);
        assert.deepEqual(await tx.collections(10), [found]);
      });
    }
  },
  {
    name: 'every operation needs its own grant and discloses nothing without it',
    async run(f) {
      const command = { ...create('saved'), externalKey: 'item' }, saved = await write(f, command);
      const ref = { ...f.collection, id: saved.ref.id }, filter = { ...f.collection, predicates: [] };
      const key = { operation: 'create', idempotencyKey: 'saved' } as const;
      type Probe = (tx: EngineTx) => Promise<unknown>;
      const probes: Array<[AdmittedScope['mode'], string, Probe[]]> = [
        ['write', 'records:write', [
          tx => mutateRecord(tx, f.collection, JSON.stringify(command)),
          tx => mutateRecord(tx, f.collection, JSON.stringify(create('new'))),
          tx => mutateRecord(tx, f.collection, 'not JSON'),
          tx => tx.receipt(key, f.collection),
          tx => tx.compareAndSet({ ...f.collection, operation: 'create', expectedSchemaVersion: 1,
            canonicalData: '{"label":"direct"}', indexes: [] })
        ]],
        ['replay', 'records:write', [tx => replayRecord(tx, f.collection, JSON.stringify(command))]],
        ['read', 'records:read', [
          tx => tx.policy([{ ...f.collection, capability: 'records:read' }]),
          tx => tx.record(ref),
          tx => tx.byKey({ ...f.collection, mode: 'external', normalizedKey: 'item' }),
          tx => tx.query({ ...filter, limit: 10 }),
          tx => tx.count(filter),
          tx => tx.exists(filter),
          tx => tx.projection(ref),
          tx => tx.endpoints([{ ...ref, kind: 'record' }])
        ]],
        // A fresh receipt lets the engine look at the pre-image, but opens no public read.
        ['write', 'records:read', [async tx => {
          await tx.receipt({ ...key, idempotencyKey: 'fresh' }, f.collection);
          return tx.record(ref);
        }]],
        ['read', 'events:read', [tx => tx.events({ ...f.collection, limit: 10 })]]
      ];
      for (const [mode, capability, attempts] of probes) for (const probe of attempts) {
        const scope = await f.admit(mode);
        for (const scopes of [scope.scopes.filter(item => item.capability !== capability), []])
          await assert.rejects(f.store.transaction({ ...scope, scopes }, probe), { code: 'FORBIDDEN' });
      }
      for (const elsewhere of [{ ...f.collection, collectionId: 'elsewhere' }, { ...f.collection, spaceId: 'elsewhere' }] as Array<typeof f.collection>) {
        await assert.rejects(f.store.transaction(await f.admit('write'), tx => createRecord(tx, elsewhere, 'not JSON')), { code: 'FORBIDDEN' });
        await assert.rejects(read(f, tx => tx.record({ ...elsewhere, id: ref.id })), { code: 'FORBIDDEN' });
      }
      for (const id of ['', '\ud800']) {
        await assert.rejects(record(f, id), { code: 'INVALID_ARGUMENT' });
        await assert.rejects(read(f, tx => tx.projection({ ...f.collection, id })), { code: 'INVALID_ARGUMENT' });
      }
      assert.equal((await events(f)).events.length, 1);
      assert.equal((await record(f, ref.id))?.revision, 1);
    }
  },
  {
    name: 'a write behind an open transaction gives up at its deadline and leaves no effect',
    async run(f, clock) {
      const { ref: { id } } = await write(f, create('start'));
      await f.store.transaction(await f.admit('write'), async tx => {
        await mutateRecord(tx, f.collection, JSON.stringify(patch(id, 'holder', 1, 'holder')));
        const scope = { ...await f.admit('write'), deadline: clock.now() + 1_000 };
        const waiting = assert.rejects(f.store.transaction(scope, other =>
          mutateRecord(other, f.collection, JSON.stringify(patch(id, 'waiting')))), { code: 'RATE_LIMITED' });
        await clock.advance(1_000);
        let timer: ReturnType<typeof setTimeout> | undefined;
        // A store without the bound would wait for this callback, which waits for it.
        const stuck = new Promise((_, reject) => {
          timer = setTimeout(() => reject(new assert.AssertionError({ message: 'still waiting after its deadline' })), 5_000);
        });
        try { await Promise.race([waiting, stuck]); } finally { clearTimeout(timer); }
      });
      assert.equal((await record(f, id))?.canonicalData, '{"label":"holder"}');
      assert.equal((await write(f, patch(id, 'waiting', 2))).replayed, false);
    }
  },
  {
    name: 'read admission cannot disclose receipts and abort rolls back staged facts',
    async run(f) {
      const command = create('saved');
      const saved = await write(f, command);
      await assert.rejects(read(f, tx => mutateRecord(tx, f.collection, JSON.stringify(command))), { code: 'FORBIDDEN' });
      for (const idempotencyKey of ['saved', 'unknown'])
        await assert.rejects(read(f, tx => tx.receipt({ operation: 'create', idempotencyKey }, f.collection)), { code: 'FORBIDDEN' });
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
