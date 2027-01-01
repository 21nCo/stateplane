import { strict as assert } from 'node:assert';
import test from 'node:test';
import {
  appendDriveEvent, appendDriveHistory, assertDriveLocks, assertDriveRevision, createDriveDeps,
  createDriveServices, driveDigest, driveTokenDigest, withDriveMutation
} from '../packages/application/dist/index.js';
import { createMemoryDriveStore } from '../packages/testing/dist/index.js';

const spaceId = 'test-space';
const ownerId = 'test-owner';
const owner = { kind: 'session', credentialId: 'test-session', userPrincipalId: ownerId };
const agent = { kind: 'api-key', credentialId: 'test-agent' };
const time = Date.UTC(2026, 0, 1);
const stamp = new Date(time).toISOString();
const collectionId = 'test-drive';
const read = { collectionId, capability: 'files:read' };
const write = { collectionId, capability: 'files:write' };
const root = { collectionId, name: 'Drive', reserved: false, revision: 1, createdAt: stamp, updatedAt: stamp, deletedAt: null };
const parent = { collectionId, parentId: null };
const folder = (nodeId, parentId = null) => ({
  collectionId, nodeId, parentId, name: nodeId, kind: 'folder', state: 'folder', headVersion: null,
  verifiedVersion: null, sha256: null, bytes: null, mimeType: null, revision: 1, createdAt: stamp, updatedAt: stamp, deletedAt: null
});

function setup(options = {}) {
  let clock = time;
  const now = () => clock;
  const store = createMemoryDriveStore({ spaceId, ownerId, now, roots: [root],
    agents: [{ credentialId: agent.credentialId, principalId: 'test-principal', access: [read, write] }], ...options });
  function run(fn, access = [write], credential = owner, mode = 'replay') {
    return store.transaction({ credential, spaceId, deadline: now() + 30_000, mode, access }, fn);
  }
  return { store, run, now, advance(ms) { clock += ms; } };
}

async function save(tx, node, operation = 'mkdir', idempotencyKey = node.nodeId, bind) {
  const beforeRevision = node.revision === 1 ? null : node.revision - 1;
  const intent = { operation, idempotencyKey, sourceCollectionId: collectionId, destinationCollectionId: null,
    requestDigest: await driveDigest({ operation, node }) };
  return withDriveMutation(tx, intent, async () => {
    const eventId = 'test-event-' + idempotencyKey;
    const { nodeId, revision, name, parentId } = node;
    await tx.saveNode(node, beforeRevision);
    if (bind) await bind();
    await appendDriveHistory(tx, node, eventId);
    await appendDriveEvent(tx, { eventId, collectionId, nodeId, operation, revision,
      oldParentId: null, oldName: null, newParentId: parentId, newName: name });
    return { collectionId, nodeId, revision, beforeRevision, sha256: node.sha256, version: node.headVersion };
  });
}

test('Drive hashes canonical data and rejects ambiguous or executable fields', async () => {
  assert.equal(await driveDigest({ b: [1, { a: true }], a: null }), await driveDigest({ a: null, b: [1, { a: true }] }));
  assert.notEqual(await driveDigest([1, 2]), await driveDigest([2, 1]));
  for (const input of [{ get bad() { assert.fail(); } }, [undefined], NaN, [, 1]])
    await assert.rejects(driveDigest(input), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => assertDriveRevision({ revision: 2, sha256: 'test-digest' }, 1),
    { code: 'REVISION_CONFLICT', details: { currentRevision: 2 } });
});

test('dispatch rejects malformed commands before admission', async () => {
  const store = { transaction() { assert.fail(); }, seal() { assert.fail(); }, open() { assert.fail(); } };
  const services = createDriveServices(createDriveDeps({ store, blobs: {}, multipart: {} }));
  const rename = { op: 'rename', collectionId, name: 'next', nodeId: 'a', expectedRevision: 1, idempotencyKey: 'test' };
  for (const cmd of [null, { ...rename, op: 'verify' }, { ...rename, name: '..' }, { ...rename, expectedRevision: 0 },
    { ...rename, extra: true }, { ...rename, idempotencyKey: '' }, { ...rename, op: 'move', to: parent,
      overwrite: { nodeId: 'b', expectedRevision: Number.MAX_SAFE_INTEGER + 1 } }])
    await assert.rejects(services.mutate(owner, spaceId, cmd), { code: 'INVALID_ARGUMENT' });
});

test('receipt replay precedes CAS, survives readOnly and expires on the authority clock', async () => {
  const { store, run, advance } = setup({ receiptTtlMs: 50 });
  const node = folder('first');
  const first = await run(tx => save(tx, node));
  first.nodeId = 'tampered';
  store.setReadOnly(true);
  const replay = await run(tx => save(tx, node));
  assert.equal(replay.replayed, true);
  assert.equal(replay.nodeId, node.nodeId);
  assert.equal(first.receiptId, replay.receiptId);
  await assert.rejects(run(tx => save(tx, { ...node, name: 'changed' })), { code: 'IDEMPOTENCY_MISMATCH' });
  advance(50);
  await assert.rejects(run(tx => save(tx, node)), { code: 'SPACE_UNAVAILABLE' });
  store.setReadOnly(false);
  await assert.rejects(run(tx => save(tx, node)), { code: 'REVISION_CONFLICT' });
  assert.equal(store.jobs().length, 1);
});

test('every view of a new receipt gets the times of the commit and nothing else', async () => {
  const { run, advance } = setup();
  const node = folder('first');
  const views = await run(async tx => {
    const saved = await save(tx, node), again = await save(tx, node);
    saved.nodeId = again.nodeId = null;
    advance(25);
    return [saved, again];
  });
  const stored = await run(tx => save(tx, node));
  assert.equal(stored.committedAt, new Date(time + 25).toISOString());
  assert.equal(stored.nodeId, node.nodeId);
  assert.deepEqual(views, [{ ...stored, nodeId: null, replayed: false }, { ...stored, nodeId: null }]);
});

test('rollback, missing facts and swallowed failures leave no publication or receipt', async () => {
  const { store, run } = setup();
  const n = folder('one');
  let late;
  await assert.rejects(run(async tx => {
    late = tx.node;
    await save(tx, n);
    throw new Error('rollback');
  }), /rollback/);
  await assert.rejects(late(n), { code: 'CONFLICT' });
  await assert.rejects(run(tx => tx.saveNode(n, null)), { code: 'CONFLICT' });
  await assert.rejects(run(async tx => {
    await save(tx, n);
    void tx.saveNode(folder('bad', 'missing'), null).catch(() => {});
  }), { code: 'NOT_FOUND' });
  assert.deepEqual(store.jobs(), []);
  assert.equal((await run(tx => save(tx, n))).replayed, false);
  const feed = after => run(tx => tx.feed(collectionId, after, 100), [read], owner, 'read');
  assert.deepEqual((await feed(0)).map(e => e.position), [1]);
  assert.deepEqual(await feed(1), []);
});

test('filtered discovery, empty access, wrong capability and final revocation', async () => {
  const { run, store } = setup({ roots: [root, { ...root, collectionId: 'private', reserved: true }] });
  assert.deepEqual((await run(tx => tx.roots(false), [], agent, 'read')).items, [root]);
  await assert.rejects(run(tx => tx.node(folder('a')), [], agent, 'read'), { code: 'FORBIDDEN' });
  const reader = setup({ agents: [{ credentialId: agent.credentialId, principalId: 'test-reader', access: [read] }] });
  await assert.rejects(reader.run(tx => save(tx, folder('a')), [read], agent), { code: 'FORBIDDEN' });
  await assert.rejects(run(async tx => {
    await save(tx, folder('a'));
    store.revoke(agent.credentialId);
  }, [write], agent), { code: 'FORBIDDEN' });
  assert.deepEqual(store.jobs(), []);
  assert.equal(await run(tx => tx.node(folder('a')), [read]), null);
});

test('sibling uniqueness, cycle rejection, subtree hiding, history and restore', async () => {
  const { run } = setup();
  const a = folder('a'), b = folder('b', 'a');
  await run(tx => save(tx, a));
  await run(tx => save(tx, b));
  await assert.rejects(run(tx => save(tx, { ...folder('dup'), name: 'a' })), { code: 'ALREADY_EXISTS' });
  await assert.rejects(run(tx => tx.saveNode({ ...a, revision: 2, parentId: 'b' }, 1)), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(run(tx => tx.subtree(a, 1)), { code: 'SUBTREE_TOO_LARGE' });
  await run(tx => save(tx, { ...a, revision: 2, deletedAt: stamp }, 'delete', 'remove'));
  await run(async tx => {
    assert.equal(await tx.node(b), null);
    assert.equal(await tx.nodeHistory(b, 1), null);
    assert.deepEqual((await tx.list(parent, false)).items, []);
    assert.equal((await tx.list(parent, true)).items[0].nodeId, 'a');
  }, [read]);
  await run(tx => save(tx, { ...a, revision: 3 }, 'restore', 'restore'));
  assert.deepEqual(await run(tx => tx.node(b), [read]), b);
  const race = await Promise.allSettled(['x', 'y'].map(name =>
    run(tx => save(tx, { ...b, name, revision: 2 }, 'rename', name))));
  assert.equal(race.filter(r => r.status === 'fulfilled').length, 1);
  assert.equal(race.find(r => r.status === 'rejected').reason.code, 'REVISION_CONFLICT');
});

test('page continuation is bound to credential, filters and policy', async () => {
  const roots = Array.from({ length: 101 }, (_, i) => ({ ...root, name: String(i), collectionId: String(i) }));
  const { run, store } = setup({ roots });
  const list = (cursor, deleted = false, actor = owner) => run(tx => tx.roots(deleted, cursor), [], actor, 'read');
  const first = await list();
  assert.equal(first.items.length, 100);
  assert.equal((await list(first.nextCursor)).items.length, 1);
  await assert.rejects(list(first.nextCursor + 'x'), { code: 'CURSOR_INVALID' });
  await assert.rejects(list(first.nextCursor, true), { code: 'CURSOR_INVALID' });
  await assert.rejects(list(first.nextCursor, false, agent), { code: 'CURSOR_INVALID' });
  store.setReadOnly(true);
  await assert.rejects(list(first.nextCursor), { code: 'CURSOR_INVALID' });
});

test('an absent lock transfers to its node and remains bound to the granting credential', async () => {
  const { run, advance } = setup();
  const node = folder('new');
  const target = { ...parent, nameKey: node.name };
  const tokenDigest = await driveTokenDigest('test-lock');
  await run(tx => tx.acquire({ target, tokenDigest, credentialId: owner.credentialId, baseRevision: null,
    expiresAt: new Date(time + 100).toISOString() }));
  await assert.rejects(run(tx => assertDriveLocks(tx, [target])), { code: 'LOCKED' });
  await run(async tx => {
    await assertDriveLocks(tx, [target], 'test-lock');
    return save(tx, node, 'mkdir', 'new', () => tx.bindLock(target, node, tokenDigest));
  });
  assert.equal((await run(tx => tx.lock(node))).baseRevision, 1);
  await assert.rejects(run(tx => assertDriveLocks(tx, [node], 'test-lock'), [write], agent), { code: 'LOCKED' });
  advance(100);
  await run(tx => assertDriveLocks(tx, [node]));
  await assert.rejects(run(tx => assertDriveLocks(tx, [node], 'test-lock')), { code: 'LOCKED' });
});

test('upload state is private, fenced and accepted parts are immutable', async () => {
  const { run } = setup();
  const sha256 = 'a'.repeat(64);
  const session = { sessionId: 'upload', collectionId, principalId: ownerId, credentialId: owner.credentialId,
    policyVersion: 1, placementGeneration: 1, target: { parentId: null, name: 'new' }, bytes: 1,
    partBytes: 5242880, partCount: 1, sha256, mimeType: 'text/plain', state: 'opening', providerUploadId: null,
    stagingKey: 'test-staging', result: null, lockDigest: null, fence: 1, attempts: 0, failureCode: null, cleanedAt: null,
    updatedAt: stamp, expiresAt: new Date(time + 1000).toISOString(), idempotencyKey: 'start', requestDigest: sha256 };
  await run(tx => tx.saveSession(session, null));
  const open = { ...session, state: 'open', fence: 2, providerUploadId: 'test-provider' };
  await run(tx => tx.saveSession(open, 1));
  assert.equal(await run(tx => tx.session('upload'), [write], agent), null);
  assert.deepEqual(await run(tx => tx.opened('start', collectionId, sha256)), open);
  await assert.rejects(run(tx => tx.saveSession(open, 1)), { code: 'CONFLICT' });
  const part = { sessionId: 'upload', partNumber: 1, bytes: 1, sha256, actualSha256: null,
    etag: null, state: 'writing', attemptFence: 1,
      leaseUntil: '9999-01-01T00:00:00.000Z' };
  await run(tx => tx.savePart(part, 2, null));
  await assert.rejects(run(tx => tx.saveSession({ ...open, state: 'completing', fence: 3 }, 2)),
    { code: 'UPLOAD_INCOMPLETE' });
  const accepted = { ...part, etag: 'test-etag', state: 'accepted', actualSha256: sha256 };
  await assert.rejects(run(tx => tx.savePart(accepted, 1, 1)), { code: 'CONFLICT' });
  await run(tx => tx.savePart(accepted, 2, 1));
  await assert.rejects(run(tx => tx.savePart(accepted, 2, 1)), { code: 'CONFLICT' });
  assert.deepEqual(await run(tx => tx.parts('upload')), [accepted]);
});

test('verified versions reference local blobs, keep immutable history and hide the private session ID', async () => {
  const { run } = setup();
  const sha256 = 'b'.repeat(64);
  const n = { ...folder('file'), kind: 'file', mimeType: 'text/plain', sha256, bytes: 2,
    headVersion: 1, verifiedVersion: 1, state: 'verified' };
  const ref = { collectionId, nodeId: n.nodeId };
  const blob = { spaceId, sha256, objectKey: 'test-object', bytes: 2, storeChecksum: sha256,
    manifestSha256: null, verifiedAt: stamp };
  const version = { ...ref, version: 1, sha256, bytes: 2, mimeType: n.mimeType, state: 'verified',
    createdBy: ownerId, createdAt: stamp, verifiedAt: stamp, sessionId: null };
  const create = tx => save(tx, n, 'create', 'create-file', () => tx.appendVersion(version));
  await assert.rejects(run(create), { code: 'CONFLICT' });
  await run(async tx => {
    await tx.saveBlob(blob);
    const receipt = await create(tx);
    assert.deepEqual(await tx.feed(collectionId, 0, 10), []);
    return receipt;
  }, [write, read]);
  await run(async tx => {
    assert.equal(await tx.referenced(blob.objectKey), true);
    assert.deepEqual(await tx.version(ref, 1), version);
    const page = await tx.versions(ref);
    assert.equal('sessionId' in page.items[0], false);
    const h = await tx.nodeHistory(ref, 1);
    h.snapshot.name = 'detached';
    assert.equal((await tx.nodeHistory(ref, 1)).snapshot.name, n.name);
  }, [read]);
  await assert.rejects(run(tx => tx.saveBlob({ ...blob, spaceId: 'other' })), { code: 'FORBIDDEN' });
});

test('root creation reserves only the owner namespace and retries without reusing a generated ID', async () => {
  const { run } = setup();
  const create = async (tx, id) => {
    const intent = { operation: 'create_root', sourceCollectionId: id, destinationCollectionId: null,
      idempotencyKey: 'new-root', requestDigest: await driveDigest({ name: 'Second' }) };
    return withDriveMutation(tx, intent, async () => {
      const image = { ...root, collectionId: id, name: 'Second' };
      await tx.saveRoot(image, null);
      const eventId = 'root-event';
      await appendDriveHistory(tx, image, eventId);
      await appendDriveEvent(tx, { eventId, collectionId: id, nodeId: null, revision: 1, operation: 'create_root',
        oldParentId: null, oldName: null, newParentId: null, newName: image.name });
      return { collectionId: id, nodeId: null, revision: 1, beforeRevision: null, version: null, sha256: null };
    });
  };
  await assert.rejects(run(tx => create(tx, 'agent-root'), [], agent), { code: 'FORBIDDEN' });
  const first = await run(tx => create(tx, 'first-id'), []);
  const second = await run(tx => create(tx, 'second-id'), []);
  assert.deepEqual(second, { ...first, replayed: true });
});

test('a conflict includes the source hash only for an admitted reader or the owner', async () => {
  const { run } = setup();
  const conflict = tx => assertDriveRevision({ collectionId, revision: 2, sha256: 'test-digest' }, 1);
  await assert.rejects(run(conflict, [write], agent), { code: 'REVISION_CONFLICT', details: { currentRevision: 2 } });
  await assert.rejects(run(conflict, [read, write], agent),
    { code: 'REVISION_CONFLICT', details: { currentRevision: 2, currentSha256: 'test-digest' } });
});
