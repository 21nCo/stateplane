import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { createDriveDeps, createDriveServices } from '../packages/application/dist/index.js';
import { createMemoryMultipart, MemoryBlobStore } from '../packages/storage/dist/index.js';
import { createMemoryDriveStore } from '../packages/testing/dist/index.js';

const ownerId = 'test-owner';
const owner = { kind: 'session', userPrincipalId: ownerId, credentialId: 'test-session' };
const agent = credentialId => ({ kind: 'api-key', credentialId });
const from = 'alpha', to = 'beta';
const root = collectionId => ({ collectionId, parentId: null });
const under = ({ collectionId, nodeId }) => ({ collectionId, parentId: nodeId });
const ref = ({ collectionId, nodeId }) => ({ collectionId, nodeId });
const expected = ({ nodeId, revision }) => ({ nodeId, expectedRevision: revision });
const transfer = (op, source, to, name, extra) => ({
  op, collectionId: source.collectionId, ...expected(source), to, name, ...extra
});
const read = collectionId => ({ collectionId, capability: 'files:read' });
const write = collectionId => ({ collectionId, capability: 'files:write' });
const agents = [
  ['source-only', [read(from), write(from)]], ['destination-only', [write(to)]],
  ['copier', [read(from), write(to)]], ['mover', [read(from), write(from), write(to)]],
  ['writer', [write(from), read(to), write(to)]]
].map(([credentialId, access]) => ({ credentialId, principalId: 'test-' + credentialId, access }));

async function fixture(open, subtreeNodes = 10) {
  const spaceId = 'sp_' + crypto.randomUUID();
  const stamp = new Date(0).toISOString();
  const roots = [from, to].map(collectionId => ({ collectionId, name: collectionId, reserved: false,
    revision: 1, createdAt: stamp, updatedAt: stamp, deletedAt: null }));
  const store = await open({ spaceId, ownerId, roots, agents });
  let sequence = 0;
  const blobs = new MemoryBlobStore();
  const deps = createDriveDeps({ store, blobs, multipart: createMemoryMultipart(blobs),
    bounds: { subtreeNodes }, token: () => 'test-lock-' + ++sequence });
  const drive = createDriveServices(deps);
  const next = () => 'test-operation-' + ++sequence;
  const mutate = (cmd, actor = owner) => drive.mutate(actor, spaceId, { idempotencyKey: next(), ...cmd });
  const folder = (name, parent = root(from)) => mutate({ op: 'mkdir', ...parent, name });
  const stat = node => drive.stat(owner, spaceId, ref(node));
  const list = async (parent, deleted = false) => (await drive.list(owner, spaceId, parent, undefined, deleted)).items;
  const events = async id => (await drive.changes(owner, spaceId, id)).events;
  const file = (collectionId, target, data) => {
    const body = new TextEncoder().encode(data);
    return drive.write(owner, spaceId, { collectionId, target, bytes: body.length, body,
      mimeType: 'text/plain', idempotencyKey: next() });
  };
  const history = node => store.transaction({ spaceId, credential: owner, mode: 'read',
    deadline: Date.now() + 30_000, access: [read(node.collectionId)] }, tx => tx.nodeHistory(ref(node), node.revision));
  return { spaceId, deps, drive, mutate, folder, file, stat, list, events, history };
}

function oneWinner(results) {
  assert.equal(results.filter(r => r.status === 'fulfilled').length, 1);
  assert.equal(results.find(r => r.status === 'rejected').reason.code, 'INVALID_ARGUMENT');
}

export function transferCases(label, open) {
  const scenario = (title, run, limit) => test(label + ' ' + title, async () => run(await fixture(open, limit)));

  scenario('rejects cycles and replacing an ancestor, including competing moves', async ({ folder, mutate, stat }) => {
    const a = await folder('a'), b = await folder('b', under(a)), c = await folder('c', under(b));
    for (const parent of [a, b, c]) {
      await assert.rejects(mutate(transfer('move', a, under(parent), 'loop')), { code: 'INVALID_ARGUMENT' });
    }
    await assert.rejects(mutate(transfer('copy', a, under(c), 'loop')), { code: 'INVALID_ARGUMENT' });
    await assert.rejects(mutate(transfer('move', c, root(from), 'a', { overwrite: expected(a) })),
      { code: 'INVALID_ARGUMENT' });
    const other = await folder('other');
    oneWinner(await Promise.allSettled([
      mutate(transfer('move', a, under(other), 'a')), mutate(transfer('move', other, under(a), 'other'))
    ]));
    assert.equal((await stat(c)).parentId, b.nodeId);
    assert.equal([(await stat(a)).parentId, (await stat(other)).parentId].filter(id => id === null).length, 1);
  });

  scenario('limits copies and crossings without limiting a local reparent', async ({ folder, mutate, list, stat, events }) => {
    const a = await folder('a'), b = await folder('b', under(a)), c = await folder('c', under(b));
    const parent = await folder('parent');
    for (const cmd of [transfer('copy', a, root(from), 'too-big'), transfer('copy', a, root(to), 'too-big'),
      transfer('move', a, root(to), 'too-big')]) {
      await assert.rejects(mutate(cmd), { code: 'SUBTREE_TOO_LARGE', details: { limit: 2 } });
    }
    assert.deepEqual(await list(root(to)), []);
    assert.deepEqual(await events(to), []);
    const moved = await mutate(transfer('move', a, under(parent), 'new'));
    assert.equal(moved.nodeId, a.nodeId);
    assert.equal(moved.beforeRevision, 1);
    assert.equal(moved.revision, 2);
    assert.equal((await stat(b)).revision, 1);
    assert.equal((await stat(c)).parentId, b.nodeId);
    const changes = await events(from);
    assert.equal(changes.length, 5);
    const event = changes.find(e => e.operation === 'move');
    assert.deepEqual([event.oldName, event.newName, event.oldParentId, event.newParentId], ['a', 'new', null, parent.nodeId]);
    const copied = await mutate(transfer('copy', b, root(from), 'duplicate'));
    const [child] = await list(under(copied));
    assert.notEqual(copied.nodeId, b.nodeId);
    assert.notEqual(child.nodeId, c.nodeId);
    assert.equal(child.name, 'c');
    assert.equal((await stat(b)).parentId, a.nodeId);
  }, 2);

  scenario('crosses with verified bytes, fresh history, local events and replay', async f => {
    const { drive, spaceId, folder, file, mutate, list, stat, events, history } = f;
    const tree = await folder('original');
    const old = await file(from, { parentId: tree.nodeId, name: 'item' }, 'first');
    const latest = await file(from, expected(old), 'second');
    const hidden = await folder('hidden', under(tree));
    await mutate({ op: 'delete', ...ref(hidden), expectedRevision: 1 });
    const cmd = transfer('move', tree, root(to), 'new', { idempotencyKey: 'test-crossing' });
    const moved = await mutate(cmd, agent('mover'));
    assert.equal(moved.collectionId, to);
    assert.notEqual(moved.nodeId, tree.nodeId);
    assert.deepEqual(await mutate(cmd, agent('mover')), { ...moved, replayed: true });
    await assert.rejects(mutate({ ...cmd, name: 'different' }, agent('mover')), { code: 'IDEMPOTENCY_MISMATCH' });
    await assert.rejects(stat(latest), { code: 'NOT_FOUND' });
    const [deleted] = await list(root(from), true);
    assert.equal(deleted.nodeId, tree.nodeId);
    const copies = await list(under(moved));
    assert.equal(copies.length, 1);
    const [copy] = copies;
    assert.notEqual(copy.nodeId, latest.nodeId);
    assert.deepEqual([copy.name, copy.revision, copy.headVersion, copy.verifiedVersion, copy.sha256],
      ['item', 1, 1, 1, latest.sha256]);
    const versions = async n => (await drive.versions(owner, spaceId, ref(n))).items;
    const copiedVersions = await versions(copy);
    assert.equal(copiedVersions.length, 1);
    assert.equal(copiedVersions[0].createdBy, 'test-mover');
    assert.equal(await new Response((await drive.read(owner, spaceId, ref(copy), {})).body).text(), 'second');
    const created = await events(to);
    assert.equal(created.length, 1);
    const [e] = created;
    assert.deepEqual([e.operation, e.nodeId, e.newName, e.oldName, e.oldParentId], ['create', moved.nodeId, 'new', null, null]);
    const removed = (await events(from)).filter(change => change.nodeId === tree.nodeId && change.operation === 'delete');
    assert.equal(removed.length, 1);
    assert.deepEqual([removed[0].oldName, removed[0].newParentId, removed[0].newName], ['original', null, null]);
    for (const n of [moved, copy]) {
      const h = await history(n);
      assert.equal(h.eventId, e.eventId);
      assert.deepEqual(h.snapshot, await stat(n));
    }
    await mutate({ op: 'restore', ...ref(tree), expectedRevision: deleted.revision });
    assert.deepEqual((await versions(latest)).map(item => item.sha256), [latest.sha256, old.sha256]);
  }, 2);

  scenario('a file crossing reuses verified bytes and refuses a replacement with the same revision', async f => {
    const { file, deps, spaceId, mutate, stat } = f;
    const source = await file(from, { parentId: null, name: 'draft' }, 'content');
    const target = { parentId: null, name: 'final' };
    const first = await file(to, target, 'first');
    await mutate({ op: 'delete', ...ref(first), expectedRevision: 1 });
    const replacement = await file(to, target, 'replacement');
    const noStorage = createDriveServices({ ...deps, blobs: {}, multipart: {} });
    const cmd = transfer('move', source, root(to), target.name, { idempotencyKey: 'test-file-crossing' });
    const move = n => noStorage.mutate(agent('mover'), spaceId, { ...cmd, overwrite: expected(n) });
    await assert.rejects(move(first), { code: 'REVISION_CONFLICT' });
    await assert.rejects(move({ ...replacement, revision: 2 }),
      { code: 'REVISION_CONFLICT', details: { currentRevision: 1 } });
    assert.equal((await stat(replacement)).sha256, replacement.sha256);
    const result = await move(replacement);
    assert.notEqual(result.nodeId, source.nodeId);
    assert.deepEqual([result.collectionId, result.revision, result.version, result.sha256], [to, 1, 1, source.sha256]);
    await assert.rejects(stat(source), { code: 'NOT_FOUND' });
    deps.store.revoke('mover');
    await assert.rejects(move(replacement), { code: 'FORBIDDEN' });
  });

  scenario('copies only verified content and keeps pending uploads reachable', async f => {
    const { drive: { driveUploads }, spaceId, file, mutate, stat, list } = f;
    const target = { parentId: null, name: 'source' };
    const original = await file(from, target, 'verified');
    const replace = await file(to, { ...target, name: 'existing' }, 'prior');
    const body = new Blob(['pending']);
    const sha256 = createHash('sha256').update('pending').digest('hex');
    const { sessionId } = await driveUploads.open(owner, spaceId, { collectionId: from, target: expected(original),
      mimeType: 'text/plain', bytes: body.size, sha256, idempotencyKey: 'test-open' });
    const session = { collectionId: from, sessionId };
    await driveUploads.part(owner, spaceId, { ...session, idempotencyKey: 'test-part', body: body.stream(),
      part: { partNumber: 1, bytes: body.size, sha256 } });
    const pending = await driveUploads.complete(owner, spaceId, { ...session, idempotencyKey: 'test-complete' });
    const overwrite = { overwrite: expected(replace) };
    await assert.rejects(mutate(transfer('move', pending, root(to), 'existing', overwrite)), { code: 'VERSION_PENDING' });
    assert.equal((await stat(replace)).sha256, replace.sha256);
    const copy = await mutate(transfer('copy', pending, root(to), 'existing', overwrite));
    assert.deepEqual([copy.version, copy.sha256, copy.beforeRevision], [1, original.sha256, null]);
    assert.notEqual(copy.nodeId, replace.nodeId);
    assert.equal((await stat(pending)).state, 'pending');
    assert.equal((await list(root(to), true))[0].nodeId, replace.nodeId);
  });

  scenario('requires each explicit grant before disclosing a collision or changing either tree', async f => {
    const { folder, mutate, events, stat } = f;
    const source = await folder('source'), dest = await folder('taken', root(to));
    for (const op of ['move', 'copy']) {
      for (const id of ['source-only', 'destination-only'])
        await assert.rejects(mutate(transfer(op, source, root(to), 'taken'), agent(id)),
          { code: 'NOT_FOUND' });
      await assert.rejects(mutate(transfer(op, source, root(to), 'available'), agent('writer')), { code: 'FORBIDDEN' });
    }
    await assert.rejects(mutate(transfer('move', source, root(to), 'move'), agent('copier')), { code: 'FORBIDDEN' });
    assert.equal((await events(from)).length, 1);
    assert.equal((await events(to)).length, 1);
    assert.equal((await stat(dest)).revision, 1);
    const copy = await mutate(transfer('copy', source, root(to), 'copy'), agent('copier'));
    assert.equal((await stat(copy)).name, 'copy');
    assert.equal((await stat(source)).revision, 1);
  });

  scenario('checks overwrite identity and both revisions, and rolls back a late failure', async f => {
    const { folder, mutate, deps, spaceId, stat, list, events } = f;
    const source = await folder('source'), dest = await folder('dest', root(to));
    const overwrite = expected(dest);
    const cmd = transfer('move', source, root(to), 'dest', { overwrite, idempotencyKey: 'test-overwrite' });
    await assert.rejects(mutate({ ...cmd, overwrite: undefined }), { code: 'ALREADY_EXISTS' });
    for (const change of [{ expectedRevision: 2 }, { overwrite: { ...overwrite, expectedRevision: 2 } },
      { overwrite: { ...overwrite, nodeId: 'wrong' } }, { name: 'missing' }])
      await assert.rejects(mutate({ ...cmd, ...change }), { code: 'REVISION_CONFLICT' });
    const faulty = createDriveServices({ ...deps, hooks: { ...deps.hooks, async appendDriveEvent(tx, event) {
      await deps.hooks.appendDriveEvent(tx, event);
      if (event.operation === 'delete') throw new Error('test interruption');
    } } });
    await assert.rejects(faulty.mutate(owner, spaceId, cmd), /test interruption/);
    for (const n of [source, dest]) {
      assert.equal((await stat(n)).revision, 1);
      assert.equal((await events(n.collectionId)).length, 1);
    }
    const moved = await mutate(cmd);
    assert.equal(moved.replayed, false);
    assert.equal((await list(root(to), true))[0].nodeId, dest.nodeId);
    assert.deepEqual((await list(root(to))).map(n => n.nodeId), [moved.nodeId]);
    await assert.rejects(mutate({ ...cmd, overwrite: { ...overwrite, expectedRevision: 2 } }), { code: 'IDEMPOTENCY_MISMATCH' });
  });

  scenario('revocation before commit rolls back both trees and their events', async f => {
    const { folder, deps, spaceId, list, events, stat } = f;
    const source = await folder('source');
    const principal = agent('mover');
    const revoking = createDriveServices({ ...deps, hooks: { ...deps.hooks, async appendDriveEvent(tx, event) {
      await deps.hooks.appendDriveEvent(tx, event);
      if (event.operation === 'delete') deps.store.revoke(principal.credentialId);
    } } });
    const cmd = transfer('move', source, root(to), 'dest', { idempotencyKey: 'test-revoke' });
    await assert.rejects(revoking.mutate(principal, spaceId, cmd), { code: 'FORBIDDEN' });
    assert.equal((await stat(source)).revision, 1);
    assert.deepEqual(await list(root(to)), []);
    assert.deepEqual(await events(to), []);
    assert.equal((await events(from)).length, 1);
  });

  scenario('matches locks independently, including descendants, replacement and absent names', async f => {
    const { drive: { driveLocks }, spaceId, folder, mutate } = f;
    const lock = async target => (await driveLocks.acquire(owner, spaceId, target)).lockToken;
    const source = await folder('locked-tree'), child = await folder('child', under(source));
    const childToken = await lock(ref(child));
    const cmd = transfer('move', source, root(to), 'new');
    await assert.rejects(mutate(cmd), { code: 'LOCKED' });
    await driveLocks.release(owner, spaceId, ref(child), childToken);
    const lockToken = await lock(ref(source));
    const destinationLockToken = await lock({ ...root(to), nameKey: 'new' });
    for (const tokens of [{ lockToken }, { destinationLockToken },
      { lockToken: destinationLockToken, destinationLockToken: lockToken }])
      await assert.rejects(mutate({ ...cmd, ...tokens }), { code: 'LOCKED' });
    const moved = await mutate({ ...cmd, lockToken, destinationLockToken });
    assert.equal(await driveLocks.check(owner, spaceId, ref(moved), destinationLockToken), 1);
    const other = await folder('other', root(to));
    const replace = transfer('move', other, root(to), 'new', { overwrite: expected(moved) });
    await assert.rejects(mutate(replace), { code: 'LOCKED' });
    assert.equal((await mutate({ ...replace, destinationLockToken })).nodeId, other.nodeId);
  });

  scenario('a parent rename and a crossing cannot jointly exceed the path byte bound', async f => {
    const { folder, mutate, stat, list } = f;
    let parent = root(to);
    for (let i = 0; i < 15; i++) parent = under(await folder('x'.repeat(255), parent));
    const destination = await folder('p', parent), source = await folder('s');
    // Each operation fits separately. Together the new path would need over 4096 bytes.
    const results = await Promise.allSettled([
      mutate(transfer('move', source, under(destination), 'y'.repeat(200))),
      mutate({ op: 'rename', ...ref(destination), expectedRevision: 1, name: 'z'.repeat(100) })
    ]);
    oneWinner(results);
    const crossed = results[0].status === 'fulfilled';
    assert.equal((await stat(destination)).revision, crossed ? 1 : 2);
    assert.equal((await list(under(destination))).length, crossed ? 1 : 0);
    assert.equal((await list(root(from))).length, crossed ? 0 : 1);
  });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) transferCases('memory', createMemoryDriveStore);
