import test from 'node:test';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { createDriveDeps, createDriveServices } from '../packages/application/dist/index.js';
import { createMemoryDriveStore } from '../packages/testing/dist/index.js';
import { MemoryBlobStore } from '../packages/storage/dist/index.js';

const ownerId = 'test-owner';
const owner = { kind: 'session', credentialId: 'test-owner-session', userPrincipalId: ownerId };
const actor = credentialId => ({ kind: 'api-key', credentialId });
const collectionId = 'shared';
const reserved = 'reserved';
const top = { collectionId, parentId: null };
const read = { collectionId, capability: 'files:read' };
const reader = actor('test-reader'), manager = actor('test-manager'), nobody = actor('test-no-grant');
const agents = [[reader, [read]], [manager, [{ collectionId, capability: 'files:admin' }]], [nobody, []]]
  .map(([a, access]) => ({ ...a, principalId: 'principal-' + a.credentialId, access }));
const seed = (collectionId, name, reserved = false) => ({ collectionId, name, reserved, revision: 1,
  createdAt: new Date(0).toISOString(), updatedAt: new Date(0).toISOString(), deletedAt: null });
const byBytes = (a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b));
const names = page => page.items.map(row => row.name);
const ref = ({ collectionId, nodeId }) => ({ collectionId, nodeId });
const under = node => ({ collectionId: node.collectionId, parentId: node.nodeId });
const refused = (promise, code) => assert.rejects(promise, { code });

export function treeCases(label, open) {
  function scenario(title, run, extra = []) {
    test(label + ' Drive ' + title, { timeout: 120_000 }, async () => {
      const spaceId = 'test-space-' + crypto.randomUUID();
      const roots = [seed(collectionId, 'a'), seed(reserved, 'Backing', true), ...extra];
      const store = await open({ spaceId, ownerId, roots, agents });
      let serial = 0;
      const next = () => 'test-request-' + ++serial;
      const service = createDriveServices(createDriveDeps({ store, blobs: new MemoryBlobStore(), multipart: {} }));
      const root = (cmd, who = owner) => service.driveRoots(who, spaceId, { idempotencyKey: next(), ...cmd });
      const mutate = (cmd, who = owner) => service.mutate(who, spaceId, { idempotencyKey: next(), ...cmd });
      const mkdir = (name, p = top) => mutate({ op: 'mkdir', ...p, name });
      const file = (name, p = top) => service.write(owner, spaceId, { collectionId: p.collectionId,
        target: { parentId: p.parentId, name }, bytes: 1, mimeType: 'text/plain', body: Uint8Array.of(65),
        idempotencyKey: next() });
      const stat = node => service.stat(owner, spaceId, ref(node));
      const change = (op, node, extra = {}) => mutate({ op, ...ref(node), expectedRevision: node.revision, ...extra });
      const rootsPage = (who = owner, cursor, deleted) => service.roots(who, spaceId, cursor, deleted);
      const list = (p = top, cursor, deleted) => service.list(owner, spaceId, p, cursor, deleted);
      const resolve = path => service.resolve(owner, spaceId, collectionId, path);
      const inspect = (fn, write = false) => store.transaction({ spaceId, credential: owner,
        access: write ? [{ collectionId, capability: 'files:write' }] : [read],
        mode: write ? 'write' : 'read', deadline: Date.now() + 30_000 }, fn);
      await run({ root, mutate, mkdir, file, stat, change, rootsPage, list, resolve, inspect, service, spaceId });
    });
  }

  scenario('filters grants before root lookahead and binds cursors to the caller and trash filter',
    async ({ rootsPage, root, mutate }) => {
      assert.deepEqual(await rootsPage(nobody), { items: [], nextCursor: null });
      assert.deepEqual(names(await rootsPage(reader)), ['a']);
      assert.deepEqual(names(await rootsPage(manager)), ['a']);
      const first = await rootsPage();
      assert.equal(first.items.length, 100);
      assert.ok(first.nextCursor);
      await refused(rootsPage(reader, first.nextCursor), 'CURSOR_INVALID');
      await refused(rootsPage(owner, first.nextCursor, true), 'CURSOR_INVALID');
      const end = await rootsPage(owner, first.nextCursor);
      assert.deepEqual(names(end), ['a']);
      assert.equal(end.nextCursor, null);
      await refused(root({ op: 'create_root', name: 'X' }, manager), 'FORBIDDEN');
      await refused(mutate({ op: 'mkdir', ...top, name: 'X' }, reader), 'FORBIDDEN');
      const rename = { op: 'rename_root', collectionId, expectedRevision: 1, name: 'Å' };
      await refused(root(rename, reader), 'FORBIDDEN');
      assert.equal((await root(rename, manager)).collectionId, collectionId);
      assert.deepEqual(names(await rootsPage(reader)), ['Å']);
      await root({ op: 'delete_root', collectionId, expectedRevision: 2 }, manager);
      assert.deepEqual(names(await rootsPage(reader)), []);
      assert.deepEqual(names(await rootsPage(reader, undefined, true)), []);
      assert.deepEqual(names(await rootsPage(manager, undefined, true)), ['Å']);
    }, Array.from({ length: 99 }, (_, i) => seed('other-' + i, 'A' + i)));

  scenario('root identity survives replay, CAS, tombstones and conflicts in the visible namespace',
    async ({ root, rootsPage, mkdir, list, file, stat, service, spaceId }) => {
      const create = name => root({ op: 'create_root', name });
      const input = { op: 'create_root', name: ' e\u0301 ', idempotencyKey: 'test-create' };
      const created = await root(input);
      assert.deepEqual(await root({ ...input, name: 'é' }), { ...created, replayed: true });
      await refused(root({ ...input, name: 'É' }), 'IDEMPOTENCY_MISMATCH');
      await refused(create('é'), 'ALREADY_EXISTS');
      await create('É');
      await create('Backing');
      assert.equal((await rootsPage()).items.filter(item => item.reserved).length, 1);
      const p = { collectionId: reserved, parentId: null };
      await refused(mkdir('folder', p), 'INVALID_ARGUMENT');
      await refused(service.list(reader, spaceId, p), 'NOT_FOUND');
      await refused(service.list(nobody, spaceId, top), 'NOT_FOUND');
      await refused(root({ op: 'create_root', name: 'private', reserved: true }), 'INVALID_ARGUMENT');
      for (const cmd of [{ op: 'rename_root', name: 'x' }, { op: 'delete_root' }])
        await refused(root({ ...cmd, collectionId: reserved, expectedRevision: 1 }), 'FORBIDDEN');
      await refused(file('é', p), 'ALREADY_EXISTS');
      const child = await mkdir('child', { collectionId: created.collectionId, parentId: null });
      const del = { op: 'delete_root', collectionId: created.collectionId, expectedRevision: 1 };
      await refused(root({ ...del, expectedRevision: 2 }), 'REVISION_CONFLICT');
      await root(del);
      await refused(stat(child), 'NOT_FOUND');
      await refused(list(under(child)), 'NOT_FOUND');
      await file('e\u0301', p);
      await refused(root({ ...del, op: 'restore_root', expectedRevision: 2 }), 'ALREADY_EXISTS');
      await refused(create('é'), 'ALREADY_EXISTS');
      await refused(root({ op: 'rename_root', collectionId, expectedRevision: 1, name: 'é' }), 'ALREADY_EXISTS');
      const raced = await Promise.allSettled([create('both'), file('both', p)]);
      assert.deepEqual(raced.filter(r => r.status === 'rejected').map(r => r.reason.code), ['ALREADY_EXISTS']);
      assert.equal([...names(await rootsPage()), ...names(await list(p))].filter(n => n === 'both').length, 1);
      const hidden = await mkdir('hidden');
      await root({ op: 'delete_root', collectionId, expectedRevision: 1 });
      await root({ op: 'restore_root', collectionId, expectedRevision: 2 });
      assert.equal((await stat(hidden)).name, 'hidden');
    });

  scenario('a concurrent create cannot escape a deleted parent', async ({ mkdir, change, stat, list }) => {
    const parent = await mkdir('parent');
    const [created, removed] = await Promise.allSettled([mkdir('new', under(parent)), change('delete', parent)]);
    assert.equal(removed.status, 'fulfilled');
    if (created.status === 'fulfilled') await refused(stat(created.value), 'NOT_FOUND');
    else assert.equal(created.reason.code, 'NOT_FOUND');
    await refused(list(under(parent)), 'NOT_FOUND');
    await change('restore', removed.value);
    assert.deepEqual(names(await list(under(parent))), created.status === 'fulfilled' ? ['new'] : []);
  });

  scenario('normalizes segments, preserves case, binds absent locks and resolves a three-level path',
    async ({ mkdir, list, resolve, mutate, service, spaceId }) => {
      for (const name of ['', ' ', '.', '..', '/', 'a/b', 'a\0b', '\ud800', 'é'.repeat(128)])
        await refused(mkdir(name), 'INVALID_ARGUMENT');
      await refused(resolve([]), 'INVALID_ARGUMENT');
      const race = await Promise.allSettled([mkdir(' e\u0301 '), mkdir('é')]);
      assert.deepEqual(race.filter(r => r.status === 'rejected').map(r => r.reason.code), ['ALREADY_EXISTS']);
      const first = await resolve(['é']);
      await mkdir('É');
      const second = await mkdir('same', under(first));
      await refused(mkdir('same ', under(first)), 'ALREADY_EXISTS');
      const target = { ...under(second), nameKey: 'end' };
      const { lockToken } = await service.driveLocks.acquire(owner, spaceId, target, 60);
      await refused(mkdir('end', under(second)), 'LOCKED');
      const cmd = { op: 'mkdir', ...under(second), name: 'end', lockToken, idempotencyKey: 'test-locked' };
      const last = await mutate(cmd);
      assert.deepEqual(await mutate(cmd), { ...last, replayed: true });
      assert.equal(await service.driveLocks.check(owner, spaceId, ref(last), lockToken), 1);
      assert.deepEqual(await resolve(['e\u0301', ' same ', 'end']), (await list(under(second))).items[0]);
      assert.deepEqual(names(await list()), ['É', 'é']);
    });

  scenario('tombstones hide all descendants including direct ID, history, version and trash reads',
    async ({ mkdir, file, list, inspect, stat, resolve, change, service, spaceId }) => {
      const a = await mkdir('a'), b = await mkdir('b', under(a)), c = await file('c', under(b));
      await refused(mkdir('bad', under(c)), 'NOT_FOUND');
      await refused(inspect(tx => tx.subtree(a, 2)), 'SUBTREE_TOO_LARGE');
      const original = await stat(a);
      await refused(inspect(tx => tx.saveNode({ ...original, parentId: b.nodeId, revision: 2 }, 1), true), 'INVALID_ARGUMENT');
      const trash = await change('delete', await mkdir('trash', under(b)));
      const tombstone = await change('delete', a);
      await refused(stat(c), 'NOT_FOUND');
      await refused(service.read(owner, spaceId, ref(c), { head: true, version: 1 }), 'NOT_FOUND');
      await refused(service.versions(owner, spaceId, ref(c)), 'NOT_FOUND');
      await refused(list(under(b), undefined, true), 'NOT_FOUND');
      await refused(resolve(['a', 'b', 'c']), 'NOT_FOUND');
      await refused(mkdir('x', under(b)), 'NOT_FOUND');
      await refused(inspect(tx => tx.subtree(b, 10)), 'NOT_FOUND');
      await inspect(async tx => {
        assert.equal(await tx.node(trash, true), null);
        assert.equal(await tx.child({ ...under(b), nameKey: 'c' }), null);
        assert.equal(await tx.nodeHistory(c, 1), null);
        assert.equal(await tx.version(c, 1), null);
      });
      assert.deepEqual(names(await list(top, undefined, true)), ['a']);
      const replacement = await mkdir('a');
      await refused(change('restore', tombstone), 'ALREADY_EXISTS');
      await change('delete', replacement);
      await change('restore', tombstone);
      assert.equal((await stat(c)).state, 'verified');
      assert.deepEqual((await inspect(tx => tx.subtree(a, 3))).map(n => n.name), ['a', 'b', 'c']);
      assert.deepEqual(names(await list(under(b), undefined, true)), ['trash']);
    });

  scenario('counts the root and UTF-8 separators on every affected descendant',
    async ({ mkdir, change, root, stat, resolve }) => {
      let p = top;
      for (let i = 0; i < 63; i++) p = under(await mkdir('d', p));
      await refused(mkdir('deep', p), 'INVALID_ARGUMENT');
      await refused(resolve(Array(64).fill('d')), 'INVALID_ARGUMENT');
      const branch = await resolve(['d']);
      await refused(change('move', branch, { to: under(await mkdir('other')), name: 'd' }), 'INVALID_ARGUMENT');
      const long = 'é'.repeat(127) + 'x';
      const path = [...Array(15).fill(long), 'é'.repeat(127)];
      assert.equal(Buffer.byteLength(['a', ...path].join('/')), 4096);
      p = top;
      for (const name of path) p = under(await mkdir(name, p));
      const leaf = await resolve(path);
      await refused(change('rename', leaf, { name: long }), 'INVALID_ARGUMENT');
      const folder = await resolve([long]);
      await refused(change('move', folder, { to: under(await resolve(['d'])), name: long }), 'INVALID_ARGUMENT');
      await refused(root({ op: 'rename_root', collectionId, name: 'aa', expectedRevision: 1 }), 'INVALID_ARGUMENT');
      assert.deepEqual(await stat(leaf), leaf);
      const deleted = await change('delete', folder);
      await root({ op: 'rename_root', collectionId, name: 'aa', expectedRevision: 1 });
      await refused(change('restore', deleted), 'INVALID_ARGUMENT');
    });

  scenario('pages 250 siblings by UTF-8 tuple with inserts on both sides of a live cursor',
    async ({ mkdir, list }) => {
      const inputs = Array.from({ length: 250 }, (_, i) => ['😀', 'É', 'Z', '\ue000', 'z'][i % 5] + i);
      for (const name of inputs.slice(0, 100)) await mkdir(name);
      assert.equal((await list()).nextCursor, null);
      for (const name of inputs.slice(100)) await mkdir(name);
      const first = await list();
      assert.equal(first.items.length, 100);
      const cursor = first.nextCursor;
      assert.ok(cursor);
      await refused(list(top, cursor + 'x'), 'CURSOR_INVALID');
      await refused(list(top, cursor, true), 'CURSOR_INVALID');
      await refused(list(under(first.items[0]), cursor), 'CURSOR_INVALID');
      await Promise.all([mkdir('A'), mkdir('🧭')]);
      const second = await list(top, cursor);
      assert.equal(second.items.length, 100);
      assert.ok(second.nextCursor);
      const third = await list(top, second.nextCursor);
      assert.equal(third.items.length, 51);
      assert.equal(third.nextCursor, null);
      const all = [first, second, third].flatMap(page => page.items);
      assert.deepEqual(all.map(n => n.name), [...inputs, '🧭'].sort(byBytes));
      assert.equal(new Set(all.map(n => n.nodeId)).size, 251);
    });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) treeCases('memory', createMemoryDriveStore);
