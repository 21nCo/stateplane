import assert from 'node:assert/strict';
import test from 'node:test';
import { createDriveDeps, createDriveServices } from '../packages/application/dist/index.js';
import { createMemoryDriveStore } from '../packages/testing/dist/index.js';

const spaceId = 'test-space';
const collectionId = 'test-drive';
const otherId = 'test-other-drive';
const owner = { kind: 'session', credentialId: 'test-session', userPrincipalId: 'test-owner' };
const agent = { kind: 'api-key', credentialId: 'test-agent' };
const read = { collectionId, capability: 'files:read' };
const page = { operation: 'changes', collectionId };
const start = Date.UTC(2026, 0, 1);

function fixture(afterMutation) {
  let time = start;
  let serial = 0;
  const now = () => time;
  const stamp = new Date(time).toISOString();
  const store = createMemoryDriveStore({ spaceId, ownerId: owner.userPrincipalId, now,
    roots: [collectionId, otherId].map(id => ({ collectionId: id, name: id, reserved: false,
      revision: 1, createdAt: stamp, updatedAt: stamp, deletedAt: null })),
    agents: [{ credentialId: agent.credentialId, principalId: 'test-agent-principal', access: [read] }] });
  const serviceStore = afterMutation ? { ...store,
    transaction(scope, work) {
      if (scope.mode === 'read') return store.transaction(scope, work);
      return store.transaction({ ...scope, access: [...scope.access, read] }, async tx => {
        const value = await work(tx);
        if (!value.replayed) await afterMutation(tx);
        return value;
      });
    }
  } : store;
  const { changes, mutate } = createDriveServices(createDriveDeps({
    store: serviceStore, now, id: () => 'test-id-' + ++serial, blobs: {}, multipart: {}
  }));
  const poll = (cursor, actor = owner, collection = collectionId) => changes(actor, spaceId, collection, cursor);
  const mkdir = (name, id = collectionId) =>
    mutate(owner, spaceId, { op: 'mkdir', collectionId: id, parentId: null, name, idempotencyKey: name });
  const transaction = work => store.transaction({
    credential: owner, spaceId, mode: 'read', access: [read], deadline: now() + 30_000
  }, work);
  return { store, poll, mkdir, transaction, advance(ms) { time += ms; } };
}

test('Drive changes keeps the resume position on empty pages and pages committed events by collection', async () => {
  const { poll, mkdir, store } = fixture();
  const empty = await poll();
  assert.deepEqual(empty.events, []);
  const quiet = await poll(empty.nextCursor);
  assert.deepEqual(quiet.events, []);
  await mkdir('test-other', otherId);
  const names = Array.from({ length: 101 }, (_, i) => 'folder-' + i);
  for (const name of names) await mkdir(name);
  const first = await poll(quiet.nextCursor);
  const last = await poll(first.nextCursor);
  assert.deepEqual(first.events.map(event => event.newName), names.slice(0, 100));
  assert.deepEqual(last.events.map(event => event.newName), names.slice(100));
  assert.deepEqual((await poll(last.nextCursor)).events, []);
  assert.equal(new Set([...first.events, ...last.events].map(event => event.eventId)).size, names.length);
  assert.equal(store.jobs().length, 102);
});

test('Drive changes rejects tampered, foreign, stale and noncanonical cursors after admission', async () => {
  const { poll, mkdir, transaction, store, advance } = fixture();
  const { nextCursor } = await poll();
  const forged = (nextCursor[0] === 'A' ? 'B' : 'A') + nextCursor.slice(1);
  await assert.rejects(poll(forged), { code: 'CURSOR_INVALID' });
  await assert.rejects(poll(nextCursor, owner, otherId), { code: 'CURSOR_INVALID' });
  await assert.rejects(poll(nextCursor, agent), { code: 'CURSOR_INVALID' });
  const malformed = await transaction(async tx => ['-1', '-0', '00', '1e2', '1\n', '9007199254740992']
    .map(value => store.seal(tx.scope, page, value)));
  for (const cursor of malformed) await assert.rejects(poll(cursor), { code: 'CURSOR_INVALID' });
  await mkdir('test-visible-folder');
  const granted = await poll(undefined, agent);
  assert.deepEqual(granted.events.map(event => event.newName), ['test-visible-folder']);
  store.revoke(agent.credentialId);
  await assert.rejects(poll(granted.nextCursor, agent), { code: 'FORBIDDEN' });
  await assert.rejects(poll('test-invalid-cursor', agent), { code: 'FORBIDDEN' });
  await assert.rejects(poll(nextCursor), { code: 'CURSOR_INVALID' });
  const fresh = await poll();
  advance(86_400_000);
  await assert.rejects(poll(fresh.nextCursor), { code: 'CURSOR_INVALID' });
});

test('Drive changes omits provisional events and rollback removes the event and job', async () => {
  let rollback = true;
  const { poll, mkdir, store } = fixture(async tx => {
    assert.deepEqual(await tx.feed(collectionId, 0, 100), []);
    if (rollback) throw new Error('test rollback');
  });
  await assert.rejects(mkdir('test-folder'), /test rollback/);
  const empty = await poll();
  assert.deepEqual(empty.events, []);
  assert.deepEqual(store.jobs(), []);
  rollback = false;
  const receipt = await mkdir('test-folder');
  assert.equal((await mkdir('test-folder')).receiptId, receipt.receiptId);
  const { events } = await poll(empty.nextCursor);
  assert.equal(events.length, 1);
  assert.equal(events[0].newName, 'test-folder');
  assert.deepEqual(store.jobs(), [{ name: 'drive.changed', eventId: events[0].eventId }]);
});
