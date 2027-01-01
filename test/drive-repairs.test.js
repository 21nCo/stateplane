import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { checkedBody, createDriveDeps, createDriveServices, driveDigest, runDriveTransaction, TransportFailure } from '../packages/application/dist/index.js';
import { verifyUpload } from '../packages/application/dist/drive/verify.js';
import { fingerprint } from '../packages/engine/dist/index.js';
import { createMemoryMultipart, MemoryBlobStore } from '../packages/storage/dist/index.js';
import { createMemoryDriveStore } from '../packages/testing/dist/index.js';
import { localDatabaseUrl } from '../scripts/local-db-url.mjs';

const spaceId = 'test-space', ownerId = 'test-owner', collectionId = 'test-drive';
const owner = { kind: 'session', credentialId: 'test-session', userPrincipalId: ownerId };
const agent = { kind: 'api-key', credentialId: 'test-agent' };
const writer = { kind: 'api-key', credentialId: 'test-writer' };
const at = { collectionId, parentId: null };
const data = new TextEncoder().encode('content');
const sha256 = createHash('sha256').update(data).digest('hex');

function setup(extra = {}) {
  const stamp = new Date(0).toISOString();
  const access = ['files:read', 'files:write'].map(capability => ({ collectionId, capability }));
  const store = createMemoryDriveStore({ spaceId, ownerId, ...extra,
    roots: [{ collectionId, name: 'Drive', reserved: false, revision: 1, createdAt: stamp, updatedAt: stamp, deletedAt: null }],
    agents: [{ credentialId: agent.credentialId, principalId: 'test-principal', access },
      { credentialId: writer.credentialId, principalId: 'test-writer', access: [access[1]] }] });
  const blobs = new MemoryBlobStore();
  const multipart = { ...createMemoryMultipart(blobs) };
  const options = { store, blobs, multipart, ...extra };
  const drive = createDriveServices(createDriveDeps(options));
  const open = (key = 'test-open', target = { parentId: null, name: 'file' }) => drive.driveUploads.open(agent, spaceId,
    { collectionId, bytes: data.length, sha256, mimeType: 'text/plain', idempotencyKey: key, target });
  /** Open, send the one part and complete. The version is pending until verify() has run. */
  async function send(key, target) {
    const { sessionId } = await open(key, target);
    await drive.driveUploads.part(agent, spaceId, { collectionId, sessionId, idempotencyKey: key + '-part',
      part: { partNumber: 1, bytes: data.length, sha256 }, body: new Blob([data]).stream() });
    const { nodeId } = await drive.driveUploads.complete(agent, spaceId, { collectionId, sessionId, idempotencyKey: key + '-complete' });
    return { sessionId, nodeId };
  }
  async function verify(sessionId) {
    const deps = createDriveDeps({ ...options, verification: { spaceId, collectionId, credential: agent, placementGeneration: 1 } });
    const { fence } = await store.transaction({ credential: agent, spaceId, deadline: Date.now() + 5000, mode: 'read',
      access: [{ collectionId, capability: 'files:write' }] }, tx => tx.session(sessionId));
    await verifyUpload(deps, sessionId, fence, AbortSignal.timeout(5000));
  }
  async function upload(key = 'test-upload', target) {
    const { sessionId, nodeId } = await send(key, target);
    await verify(sessionId);
    return drive.stat(owner, spaceId, { collectionId, nodeId });
  }
  return { store, blobs, multipart, options, drive, open, send, verify, upload };
}

test('a lock taken after an upload was completed does not stop its verification', async () => {
  const { drive, send, verify } = setup();
  const { sessionId, nodeId } = await send('test-upload');
  const lock = await drive.driveLocks.acquire(owner, spaceId, { collectionId, nodeId });
  await verify(sessionId);
  const node = await drive.stat(owner, spaceId, { collectionId, nodeId });
  assert.equal(node.state, 'verified');
  assert.equal(await drive.driveLocks.check(owner, spaceId, { collectionId, nodeId }, lock.lockToken), node.revision);
});

test('a refused publication aborts the provider upload, an unknown commit keeps it', async () => {
  for (const unknown of [false, true]) {
    const { store, multipart, open } = setup();
    const aborted = [];
    const { begin, abort } = multipart;
    let uploadId;
    multipart.begin = async (...args) => {
      const result = await begin.apply(multipart, args);
      ({ uploadId } = result);
      if (unknown) store.transaction = async () => { throw new TransportFailure('COMMIT_OUTCOME_UNKNOWN'); };
      else store.revoke(agent.credentialId);
      return result;
    };
    multipart.abort = async (...args) => { aborted.push(args[1]); return abort.apply(multipart, args); };
    await assert.rejects(open(), { code: unknown ? 'COMMIT_OUTCOME_UNKNOWN' : 'FORBIDDEN' });
    assert.deepEqual(aborted, unknown ? [] : [uploadId]);
  }
});

test('a move with a lock on the source and one on the free name keeps the lock of the source', async () => {
  const { drive } = setup();
  const source = await drive.mutate(owner, spaceId, { op: 'mkdir', ...at, name: 'from', idempotencyKey: 'test-mkdir' });
  const ref = { collectionId, nodeId: source.nodeId }, free = { ...at, nameKey: 'to' };
  const held = await drive.driveLocks.acquire(owner, spaceId, ref);
  const name = await drive.driveLocks.acquire(owner, spaceId, free);
  const moved = await drive.mutate(owner, spaceId, { op: 'move', ...ref, expectedRevision: source.revision, to: at, name: 'to',
    lockToken: held.lockToken, destinationLockToken: name.lockToken, idempotencyKey: 'test-move' });
  assert.equal(await drive.driveLocks.check(owner, spaceId, ref, held.lockToken), moved.revision);
  await assert.rejects(drive.driveLocks.check(owner, spaceId, ref, name.lockToken));
});

test('the local database URL refuses a port outside the TCP range', () => {
  for (const port of [0, 65536, -1, 'x', '1e3']) assert.throws(() => localDatabaseUrl('test-password', { port }), /TCP port/);
  assert.equal(new URL(localDatabaseUrl('test-password', { port: 65535 })).port, '65535');
});

test('a read hands out its body only if rights, file, version and placement still hold after storage opened', async () => {
  const cases = [
    ['FORBIDDEN', ({ store }) => store.revoke(agent.credentialId)],
    ['NOT_FOUND', ({ remove }) => remove()],
    ['STALE_PLACEMENT', ({ move }) => move()],
    [null, ({ overwrite }) => overwrite()]
  ];
  for (const [code, change] of cases) for (const range of [undefined, 'bytes=1-2']) {
    const f = setup();
    const { nodeId, revision } = await f.upload();
    const ref = { collectionId, nodeId };
    let moved = false, cancelled = 0, armed = true, sent = false;
    const { get } = f.blobs;
    const store = { ...f.store, transaction: (scope, run) => f.store.transaction(scope, tx =>
      run(moved ? { ...tx, scope: { ...tx.scope, placementGeneration: 2 } } : tx)) };
    const blobs = { get: async (...args) => {
      const found = await get.apply(f.blobs, args);
      if (!armed || args[0].includes('/manifests/')) return found;
      armed = false;
      await change({ ...f, move: () => { moved = true; },
        remove: () => f.drive.mutate(owner, spaceId, { op: 'delete', ...ref, expectedRevision: revision, idempotencyKey: 'test-delete' }),
        overwrite: () => f.upload('test-later', { nodeId, expectedRevision: revision }) });
      const bytes = new Uint8Array(await new Response(found.body).arrayBuffer());
      return { ...found, body: new ReadableStream({ pull(c) { if (sent) c.close(); else { sent = true; c.enqueue(bytes); } },
        cancel() { cancelled++; } }, { highWaterMark: 0 }) };
    } };
    const read = createDriveServices(createDriveDeps({ ...f.options, store, blobs })).read(agent, spaceId, ref, { range });
    if (code) await assert.rejects(read, { code });
    else assert.equal(await new Response((await read).body).text(), range ? 'on' : 'content');
    await new Promise(setImmediate);
    assert.equal(cancelled, code ? 1 : 0);
  }
});

test('a receipt of a rename, move, delete or restore names the content only for a caller who may read it', async () => {
  for (const [caller, seen] of [[writer, [null, null]], [agent, [1, sha256]], [owner, [1, sha256]]]) {
    const { drive, upload } = setup();
    const { nodeId, revision } = await upload();
    const ref = { collectionId, nodeId };
    for (const [step, change] of [{ op: 'rename', name: 'second' }, { op: 'move', to: at, name: 'third' },
      { op: 'delete' }, { op: 'restore' }].entries()) {
      const command = { ...ref, ...change, expectedRevision: revision + step, idempotencyKey: 'test-' + change.op };
      const first = await drive.mutate(caller, spaceId, command), replay = await drive.mutate(caller, spaceId, command);
      assert.deepEqual([first.version, first.sha256], seen, change.op);
      assert.deepEqual(replay, { ...first, replayed: true });
    }
  }
});

test('a transaction offers the methods of the contract, also when a store keeps them on a class', async () => {
  class Raw {
    scope = { mode: 'read', access: [], readOnly: false, owner: true };
    helper = async () => 'private';
    async now() { return 7; }
    async recheck() {}
    async saveNode() {}
  }
  await runDriveTransaction(new Raw(), async tx => {
    assert.equal(await tx.now(), 7);
    assert.equal(tx.helper, undefined);
  }, async () => {});
  await assert.rejects(runDriveTransaction(new Raw(), tx => tx.saveNode({ collectionId }, null), async () => {}),
    { code: 'SPACE_UNAVAILABLE' });
});

test('a folder, a root or a folder to replace stays while another credential holds a lock inside it', async () => {
  for (const free of [false, true]) for (const way of ['delete', 'delete_root', 'overwrite']) {
    const { drive } = setup();
    const mkdir = (name, parentId = null) => drive.mutate(owner, spaceId,
      { op: 'mkdir', collectionId, parentId, name, idempotencyKey: 'test-' + name });
    const [outer, other] = [await mkdir('outer'), await mkdir('other')];
    const inner = await mkdir('inner', outer.nodeId);
    const target = free ? { collectionId, parentId: inner.nodeId, nameKey: 'free' } : { collectionId, nodeId: inner.nodeId };
    const ref = ({ nodeId, revision }) => ({ collectionId, nodeId, expectedRevision: revision });
    const remove = idempotencyKey => way === 'delete' ? drive.mutate(owner, spaceId, { op: 'delete', ...ref(outer), idempotencyKey }) :
      way === 'delete_root' ? drive.driveRoots(owner, spaceId, { op: 'delete_root', collectionId, expectedRevision: 1, idempotencyKey }) :
        drive.mutate(owner, spaceId, { op: 'move', ...ref(other), to: at, name: 'outer', idempotencyKey,
          overwrite: { nodeId: outer.nodeId, expectedRevision: outer.revision } });
    const { lockToken } = await drive.driveLocks.acquire(agent, spaceId, target);
    await assert.rejects(remove('test-refused'), { code: 'LOCKED' });
    // A lock outside of the folder, and one of the same credential inside it, do not stop a folder.
    await drive.driveLocks.release(agent, spaceId, target, lockToken);
    if (way === 'delete') {
      await drive.driveLocks.acquire(owner, spaceId, target);
      await drive.driveLocks.acquire(agent, spaceId, { collectionId, nodeId: other.nodeId });
    }
    await remove('test-done');
  }
});

test('a version that waited six hours fails, and one bad row does not stop the rest', async () => {
  let time = Date.now();
  const f = setup({ now: () => time });
  const sent = [];
  for (const name of ['one', 'two', 'three', 'broken']) sent.push(await f.send('test-' + name, { parentId: null, name }));
  const head = nodeId => f.drive.stat(owner, spaceId, { collectionId, nodeId });
  const broken = sent[3].sessionId;
  const store = { ...f.store, stalledUploads: async (...args) => (await f.store.stalledUploads(...args)).map(u =>
    u.sessionId === broken ? { ...u, transaction: async () => { throw new Error('one bad row'); } } : u) };
  const { hooks } = createDriveDeps({ ...f.options, store });
  const job = () => hooks.failStalledUploads(AbortSignal.timeout(5000));
  for (const { sessionId } of sent) await f.blobs.delete('drive/test-space/staging/' + sessionId);
  f.store.setPlacement(2);
  f.store.revoke(agent.credentialId);
  time += 21_599_000;
  assert.deepEqual(await job(), { failed: 0, left: [] });
  await assert.rejects(f.drive.driveRoots(owner, spaceId,
    { op: 'delete_root', collectionId, expectedRevision: 1, idempotencyKey: 'test-early' }), { code: 'VERSION_PENDING' });
  time += 1001;
  assert.deepEqual(await job(), { failed: 3, left: [broken] });
  for (const { nodeId } of sent.slice(0, 3)) {
    const node = await head(nodeId);
    assert.deepEqual([node.state, node.verifiedVersion], ['failed', null]);
    await f.drive.mutate(owner, spaceId, { op: 'delete', collectionId, nodeId, expectedRevision: node.revision,
      idempotencyKey: 'test-delete-' + nodeId });
  }
  assert.equal((await head(sent[3].nodeId)).state, 'pending');
});

test('a lost staging object, a changed placement and a revoked key each have a way out by themselves', async () => {
  for (const change of [f => f.blobs.delete(f.key), f => f.store.setPlacement(2), f => f.store.revoke(agent.credentialId)]) {
    let time = Date.now();
    const f = setup({ now: () => time });
    const { sessionId, nodeId } = await f.send('test-upload');
    await change({ ...f, key: 'drive/test-space/staging/' + sessionId });
    time += 21_600_000;
    assert.deepEqual(await createDriveDeps(f.options).hooks.failStalledUploads(AbortSignal.timeout(5000)), { failed: 1, left: [] });
    assert.equal((await f.drive.stat(owner, spaceId, { collectionId, nodeId })).state, 'failed');
  }
});

test('staging of an ended upload stays due until the provider has confirmed the cleanup', async () => {
  let time = Date.now();
  const f = setup({ now: () => time });
  const down = async () => { throw new Error('provider down'); };
  const { abort } = f.multipart, { delete: remove } = f.blobs;
  const key = id => 'drive/test-space/staging/' + id;
  const referenced = id => f.store.transaction({ credential: agent, spaceId, deadline: time + 5000, mode: 'read',
    access: [{ collectionId, capability: 'files:write' }] }, tx => tx.referenced(key(id)));
  const verified = await f.send('test-verified', { parentId: null, name: 'verified' });
  const aborted = await f.open('test-aborted', { parentId: null, name: 'aborted' });
  const expired = await f.open('test-expired', { parentId: null, name: 'expired' });
  f.multipart.abort = f.blobs.delete = down;
  await assert.rejects(f.verify(verified.sessionId), /provider down/);
  await f.drive.driveUploads.abort(agent, spaceId, { collectionId, sessionId: aborted.sessionId, idempotencyKey: 'test-abort' });
  async function job() {
    let cleaned = 0;
    for (const u of await f.store.expireUploads(100, time + 5000)) try {
      if (u.providerUploadId) await f.multipart.abort(u.stagingKey, u.providerUploadId);
      await f.blobs.delete(u.stagingKey);
      await u.cleaned();
      cleaned++;
    } catch { /* stays due */ }
    return cleaned;
  }
  time += 61_000;
  assert.equal(await job(), 0);
  assert.equal(await referenced(aborted.sessionId), true);
  f.multipart.abort = abort;
  f.blobs.delete = remove;
  time += 61_000;
  assert.equal(await job(), 2);
  assert.equal(await f.blobs.head(key(verified.sessionId)), null);
  assert.deepEqual(await Promise.all([verified, aborted, expired].map(s => referenced(s.sessionId))), [false, false, true]);
  time += 86_400_000;
  assert.equal(await job(), 1);
  time += 86_400_000;
  assert.equal(await job(), 0);
});

test('a part is not written twice under one provider upload while the first call may still write', async () => {
  for (const uncertain of [true, false]) {
    let time = Date.now();
    const f = setup({ now: () => time });
    const { putPart } = f.multipart;
    const { sessionId } = await f.open();
    const part = () => f.drive.driveUploads.part(agent, spaceId, { collectionId, sessionId, idempotencyKey: 'test-part',
      part: { partNumber: 1, bytes: data.length, sha256 }, body: new Blob([data]).stream() });
    let calls = 0;
    f.multipart.putPart = async (...args) => {
      calls++;
      if (uncertain) await new Response(args[3]).arrayBuffer();
      throw new Error('connection lost');
    };
    await assert.rejects(part(), { code: 'PROVIDER_UNAVAILABLE' });
    f.multipart.putPart = (...args) => { calls++; return putPart.apply(f.multipart, args); };
    if (!uncertain) {
      // The provider never got the last bytes, so it cannot have stored the part.
      await part();
      continue;
    }
    for (const wait of [0, 31_000, 28_000]) {
      time += wait;
      await assert.rejects(part(), { code: 'RECEIPT_PENDING' });
    }
    time += 32_000;
    await assert.rejects(part(), { code: 'UPLOAD_EXPIRED' });
    assert.equal(calls, 1);
    assert.equal((await f.open('test-again')).state, 'open');
  }
});

test('a part ends at its deadline when the store took the whole body and never answers', async () => {
  const f = setup({ bounds: { timeoutMs: 300 } });
  const { sessionId } = await f.open();
  const part = () => f.drive.driveUploads.part(agent, spaceId, { collectionId, sessionId, idempotencyKey: 'test-part',
    part: { partNumber: 1, bytes: data.length, sha256 }, body: new Blob([data]).stream() });
  let taken = 0, answer;
  f.multipart.putPart = async (...args) => {
    taken += (await new Response(args[3]).arrayBuffer()).byteLength;
    return new Promise(resolve => { answer = resolve; });
  };
  let timer;
  const late = new Promise((_, reject) => { timer = setTimeout(reject, 3000, new Error('waited past the deadline')); });
  await assert.rejects(Promise.race([part(), late]), { code: 'BACKPRESSURE' });
  clearTimeout(timer);
  assert.equal(taken, data.length);
  // The store may still have taken it, also when its answer comes late.
  answer({ partNumber: 1, etag: 'test-late' });
  await assert.rejects(part(), { code: 'RECEIPT_PENDING' });
});

test('a store that goes on after the deadline gets an error, and the part of the retry counts', async () => {
  for (const [chunks, reads] of [[1, 0], [2, 0], [2, 1], [3, 1]]) {
    const f = setup({ bounds: { timeoutMs: 300 } });
    const { putPart } = f.multipart;
    const { sessionId } = await f.open();
    const pieces = Array.from({ length: chunks }, (_, i) => data.slice(i * 2, i === chunks - 1 ? undefined : i * 2 + 2));
    const part = () => f.drive.driveUploads.part(agent, spaceId, { collectionId, sessionId, idempotencyKey: 'test-part',
      part: { partNumber: 1, bytes: data.length, sha256 },
      body: new ReadableStream({ start(c) { for (const piece of pieces) c.enqueue(piece); c.close(); } }) });
    let goOn;
    const stalled = new Promise(resolve => { goOn = resolve; });
    const stored = [];
    let late;
    f.multipart.putPart = (key, uploadId, number, stream, bytes) => {
      late = (async () => {
        const reader = stream.getReader();
        for (let i = 0; i < reads; i++) await reader.read();
        await stalled;
        while (!(await reader.read()).done);
        stored.push('late');
      })();
      late.catch(() => {});
      return late.then(() => ({ partNumber: number, etag: 'test-late', size: bytes }));
    };
    let timer;
    const limit = new Promise((_, reject) => { timer = setTimeout(reject, 3000, new Error('waited past the deadline')); });
    await assert.rejects(Promise.race([part(), limit]), { code: 'BACKPRESSURE' });
    clearTimeout(timer);
    goOn();
    await assert.rejects(late, undefined, `${chunks} chunks, stalled after ${reads} reads`);
    // The slot is free, so the store never got the last bytes.
    f.multipart.putPart = (...args) => { stored.push('retry'); return putPart.apply(f.multipart, args); };
    await part();
    assert.deepEqual(stored, ['retry']);
    await f.drive.driveUploads.complete(agent, spaceId, { collectionId, sessionId, idempotencyKey: 'test-complete' });
  }
});

test('after an unknown commit the session names the provider upload, whether it landed or was rolled back', async () => {
  for (const landed of [true, false]) {
    const f = setup();
    const { begin } = f.multipart, { transaction } = f.store;
    let uploadId, aborts = 0;
    f.multipart.abort = async () => { aborts++; };
    f.multipart.begin = async (...args) => {
      ({ uploadId } = await begin.apply(f.multipart, args));
      f.store.transaction = async (...call) => {
        f.store.transaction = transaction;
        if (landed) await transaction(...call);
        throw new TransportFailure('COMMIT_OUTCOME_UNKNOWN');
      };
      return { uploadId };
    };
    const { sessionId, state } = await f.open();
    assert.equal(state, 'open');
    const session = await transaction({ credential: agent, spaceId, deadline: Date.now() + 5000, mode: 'read',
      access: [{ collectionId, capability: 'files:write' }] }, tx => tx.session(sessionId));
    assert.deepEqual([session.providerUploadId, aborts], [uploadId, 0]);
  }
});

test('one check of length and digest passes a body through or errors it', async () => {
  const run = (bytes, hash, check) => new Response(checkedBody(new Blob([data]).stream(), { bytes, sha256: hash },
    () => new Error('corrupt'), check)).text();
  assert.equal(await run(data.length, sha256), 'content');
  for (const bad of [[data.length - 1, sha256], [data.length + 1, sha256], [data.length, '0'.repeat(64)]])
    await assert.rejects(run(...bad), /corrupt/);
  await assert.rejects(run(data.length, sha256, () => { throw new Error('stopped'); }), /stopped/);
});

test('Drive hashes a request as the engine does, with keys in UTF-8 order', async () => {
  const request = { '\u{10000}': 1, '\uE000': [null, { b: 'x', a: true }], z: 2, aa: 3, a: 4 };
  assert.equal(await driveDigest(request), await fingerprint(request));
});
