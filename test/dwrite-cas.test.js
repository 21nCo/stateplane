import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { createDriveDeps, createDriveServices } from '../packages/application/dist/index.js';
import { createDriveWrite } from '../packages/application/dist/drive/write.js';
import { createMemoryDriveStore } from '../packages/testing/dist/index.js';
import { createMemoryMultipart, MemoryBlobStore } from '../packages/storage/dist/index.js';

const owner = { kind: 'session', credentialId: 'test-session', userPrincipalId: 'test-owner' };
const sha = value => createHash('sha256').update(value).digest('hex');
const named = (name, parentId = null) => ({ name, parentId });
const replace = ({ nodeId, revision }) => ({ nodeId, expectedRevision: revision });
const ref = ({ collectionId, nodeId }) => ({ collectionId, nodeId });
const replay = original => ({ ...original, replayed: true });

export async function fixture(open) {
  const spaceId = 'test-space-' + randomUUID();
  const store = await open({ spaceId, ownerId: owner.userPrincipalId });
  const blobs = new MemoryBlobStore();
  const deps = createDriveDeps({ store, blobs, multipart: createMemoryMultipart(blobs),
    bounds: { wholeFileBytes: 1024 } });
  const drive = createDriveServices(deps);
  const root = name => drive.driveRoots(owner, spaceId, { op: 'create_root', name, idempotencyKey: name });
  const first = await root('Documents');
  const { collectionId } = first;
  function run(work, capability = 'files:read', mode = 'read') {
    return store.transaction({ credential: owner, spaceId, mode, access: [{ collectionId, capability }],
      deadline: Date.now() + 30_000 }, work);
  }
  const input = (idempotencyKey, target, text = 'one', extra) => ({
    collectionId, idempotencyKey, target, bytes: Buffer.byteLength(text), body: Buffer.from(text),
    mimeType: 'text/plain', ...extra
  });
  const write = (...args) => drive.write(owner, spaceId, input(...args));
  const mutate = (op, node, idempotencyKey, extra) =>
    drive.mutate(owner, spaceId, { op, collectionId, ...replace(node), idempotencyKey, ...extra });
  const stat = node => drive.stat(owner, spaceId, ref(node));
  return { spaceId, owner, store, blobs, deps, drive, collectionId, first, root, run, write, mutate, stat, input };
}

export function writeCases(label, open) {
  test(label + ' concurrent create replays once and two writers on the same revision have one winner', async () => {
    const { write, stat, drive, spaceId, run, root, first, collectionId } = await fixture(open);
    assert.deepEqual(await root('Documents'), replay(first));
    const history = await run(tx => tx.rootHistory(collectionId, 1), 'files:admin');
    assert.equal(history.snapshot.name, 'Documents');
    const created = await Promise.all([write('new', named('note')), write('new', named('note'))]);
    const file = created.find(r => !r.replayed);
    assert.deepEqual(created.find(r => r.replayed), replay(file));
    assert.equal(file.sha256, sha('one'));
    assert.equal(file.beforeRevision, null);
    await assert.rejects(write('other', named('note')), { code: 'ALREADY_EXISTS' });
    const writers = ['two', 'three'];
    const race = await Promise.allSettled(writers.map(text => write(text, replace(file), text)));
    assert.equal(race.filter(r => r.status === 'fulfilled').length, 1);
    const index = race.findIndex(r => r.status === 'fulfilled');
    const winner = race[index].value;
    assert.equal(winner.sha256, sha(writers[index]));
    assert.equal(winner.beforeRevision, 1);
    assert.equal(winner.revision, 2);
    const conflict = race[1 - index].reason;
    assert.equal(conflict.code, 'REVISION_CONFLICT');
    assert.deepEqual(conflict.details, { currentRevision: 2, currentSha256: winner.sha256 });
    const retry = (body, extra) => write(writers[index], replace(file), body, extra);
    assert.deepEqual(await retry(writers[index]), replay(winner));
    await assert.rejects(retry('different'), { code: 'IDEMPOTENCY_MISMATCH' });
    await assert.rejects(retry(writers[index], { mimeType: 'text/html' }), { code: 'IDEMPOTENCY_MISMATCH' });
    await assert.rejects(write(writers[index], replace(winner), writers[index]), { code: 'IDEMPOTENCY_MISMATCH' });
    const node = await stat(file);
    assert.equal(node.verifiedVersion, 2);
    const versions = await drive.versions(owner, spaceId, ref(file));
    assert.deepEqual(versions.items.map(v => v.version), [2, 1]);
    assert.ok(versions.items.every(v => !('sessionId' in v)));
    await assert.rejects(drive.versions(owner, spaceId, ref(file), 'test-invalid'), { code: 'CURSOR_INVALID' });
    const original = await drive.read(owner, spaceId, ref(file), { version: 1 });
    assert.equal(await new Response(original.body).text(), 'one');
    await run(async tx => {
      const old = await tx.nodeHistory(ref(file), 1);
      const latest = await tx.nodeHistory(ref(file), 2);
      assert.equal(old.snapshot.sha256, file.sha256);
      assert.deepEqual(latest.snapshot, node);
      assert.notEqual(old.eventId, latest.eventId);
      assert.equal(await tx.nodeHistory(ref(file), 3), null);
    });
  });

  test(label + ' rename, deletion and restore respect sibling names, hidden ancestors and history', async () => {
    const { drive, write, mutate, stat, run, spaceId, collectionId } = await fixture(open);
    const folder = await drive.mutate(owner, spaceId,
      { op: 'mkdir', collectionId, ...named('folder'), idempotencyKey: 'folder' });
    const file = await write('inside', named('child', folder.nodeId));
    await write('sibling', named('taken'));
    await assert.rejects(mutate('rename', folder, 'collision', { name: 'taken' }), { code: 'ALREADY_EXISTS' });
    const rename = () => mutate('rename', folder, 'rename', { name: 'renamed' });
    const renamed = await rename();
    assert.equal(renamed.nodeId, folder.nodeId);
    assert.equal(renamed.revision, 2);
    assert.deepEqual(await rename(), replay(renamed));
    const deleted = await mutate('delete', renamed, 'delete');
    await assert.rejects(stat(file), { code: 'NOT_FOUND' });
    await assert.rejects(write('hidden', replace(file)), { code: 'NOT_FOUND' });
    await assert.rejects(run(tx => tx.versions(ref(file))), { code: 'NOT_FOUND' });
    await run(async tx => {
      assert.equal(await tx.nodeHistory(ref(file), 1), null);
      assert.equal(await tx.version(ref(file), 1), null);
    });
    const taken = await write('reuse', named('renamed'));
    const restore = () => mutate('restore', deleted, 'restore');
    await assert.rejects(restore(), { code: 'ALREADY_EXISTS' });
    await mutate('delete', taken, 'free');
    const restored = await restore();
    assert.deepEqual(await restore(), replay(restored));
    assert.equal(restored.revision, 4);
    assert.equal((await stat(file)).revision, 1);
    await run(async tx => {
      assert.ok((await tx.nodeHistory(ref(folder), 3)).snapshot.deletedAt);
      assert.equal((await tx.nodeHistory(ref(folder), 4)).snapshot.deletedAt, null);
      assert.equal(await tx.nodeHistory(ref(file), 2), null);
    });
  });

  test(label + ' bad digest and length leave no object, version, receipt or child', async () => {
    const { write, run, blobs, collectionId } = await fixture(open);
    const upload = extra => write('attempt', named('empty'), 'abc', extra);
    await assert.rejects(upload({ body: new Blob(['abc']).stream(), sha256: sha('xyz') }), { code: 'DIGEST_MISMATCH' });
    for (const bytes of [2, 4]) await assert.rejects(upload({ bytes }), { code: 'INVALID_ARGUMENT' });
    await assert.rejects(upload({ bytes: 1025 }), { code: 'RATE_LIMITED', retryableOverride: false });
    assert.deepEqual((await blobs.list('', 10)).keys, []);
    assert.equal(await run(tx => tx.blob(sha('abc'))), null);
    assert.equal(await run(tx => tx.child({ collectionId, parentId: null, nameKey: 'empty' })), null);
    const empty = await write('attempt', named('empty'), '');
    assert.equal(empty.replayed, false);
    assert.equal(empty.sha256, sha(''));
    assert.equal(empty.version, 1);
  });

  test(label + ' absent lock binds to the file and a released or missing token cannot overwrite', async () => {
    const { drive, spaceId, collectionId, write, mutate } = await fixture(open);
    const { lockToken } = await drive.driveLocks.acquire(owner, spaceId, { collectionId, parentId: null, nameKey: 'held' });
    await assert.rejects(write('locked', named('held')), { code: 'LOCKED' });
    const made = await write('locked', named('held'), 'one', { lockToken });
    await assert.rejects(write('lost', replace(made)), { code: 'LOCKED' });
    await assert.rejects(mutate('delete', made, 'lost'), { code: 'LOCKED' });
    const updated = await write('holder', replace(made), 'two', { lockToken });
    assert.equal(updated.revision, 2);
    await drive.driveLocks.release(owner, spaceId, ref(made), lockToken);
    await assert.rejects(write('released', replace(updated), 'three', { lockToken }), { code: 'LOCKED' });
  });

  test(label + ' lost commit acknowledgment replays the exact receipt with no new publication or provider write', async () => {
    let lost;
    const { write, drive, blobs, spaceId, collectionId, store } = await fixture(async options => {
      const inner = await open(options);
      return { ...inner, async transaction(scope, work) {
        const result = await inner.transaction(scope, work);
        if (result?.operation === 'create' && !lost) {
          lost = result;
          throw Object.assign(new Error('test lost acknowledgment'), { code: 'COMMIT_OUTCOME_UNKNOWN' });
        }
        return result;
      } };
    });
    const attempt = () => write('ambiguous', named('note'), 'abcd', {
      body: new ReadableStream({ start(controller) {
        controller.enqueue(Buffer.from('ab'));
        controller.enqueue(Buffer.from('cd'));
        controller.close();
      } }), sha256: sha('abcd')
    });
    await assert.rejects(attempt(), { code: 'COMMIT_OUTCOME_UNKNOWN' });
    const jobs = await store.jobs();
    blobs.put = async () => assert.fail('replayed a provider write');
    assert.deepEqual(await attempt(), replay(lost));
    assert.deepEqual(await store.jobs(), jobs);
    const feed = await drive.changes(owner, spaceId, collectionId);
    assert.equal(feed.events.filter(e => e.nodeId === lost.nodeId).length, 1);
  });

  test(label + ' pending heads keep the previous verified version, only the bound session and fence can finish', async () => {
    const { drive, deps, write, run, stat, collectionId, spaceId } = await fixture(open);
    const file = await write('create', named('pending'));
    const uploads = drive.driveUploads;
    const verify = createDriveDeps({ ...deps, verification: { credential: owner, spaceId, collectionId,
      placementGeneration: 1 } }).hooks.verifyUpload;
    async function pending(current, body, expected) {
      const { sessionId } = await uploads.open(owner, spaceId, { collectionId, target: replace(current),
        mimeType: 'text/plain', bytes: body.length, sha256: sha(expected), idempotencyKey: 'open-' + body });
      const target = { sessionId, collectionId };
      await uploads.part(owner, spaceId, { ...target, part: { partNumber: 1, bytes: body.length, sha256: sha(body) },
        body: new Blob([body]).stream(), idempotencyKey: 'part-' + body });
      await uploads.complete(owner, spaceId, { ...target, idempotencyKey: 'commit-' + body });
      return run(tx => tx.session(sessionId), 'files:write');
    }
    const first = await pending(file, 'bad', 'xyz');
    assert.equal((await stat(file)).verifiedVersion, 1);
    const finish = (s, fence) => run(async tx => {
      await tx.finishVersion(ref(file), s.result.version, s.sessionId, fence, 'failed');
      assert.fail('a stale transition was accepted');
    }, 'files:write', 'write');
    await assert.rejects(finish(first, first.fence - 1), { code: 'CONFLICT' });
    await assert.rejects(finish({ ...first, sessionId: 'wrong' }, first.fence), { code: 'CONFLICT' });
    const settle = s => verify(s.sessionId, s.fence, new AbortController().signal);
    await settle(first);
    const failed = await stat(file);
    assert.equal(failed.state, 'failed');
    assert.equal(failed.verifiedVersion, 1);
    await assert.rejects(finish(first, first.fence), { code: 'CONFLICT' });
    const second = await pending(failed, 'good', 'good');
    await settle(second);
    const verified = await stat(file);
    assert.equal(verified.verifiedVersion, 3);
    assert.equal(verified.revision, 5);
    assert.equal((await run(tx => tx.nodeHistory(ref(file), 4))).snapshot.state, 'pending');
    assert.equal((await run(tx => tx.version(ref(file), 3))).state, 'verified');
    const stale = await pending(verified, 'late', 'late');
    await assert.rejects(write('supersede', replace(await stat(file)), 'latest'), { code: 'VERSION_PENDING' });
    await settle(stale);
    const latest = await write('supersede', replace(await stat(file)), 'latest');
    await assert.rejects(finish(stale, stale.fence), { code: 'CONFLICT' });
    assert.equal((await stat(file)).sha256, latest.sha256);
  });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  writeCases('memory', createMemoryDriveStore);

  test('a detached or retargeted reference cannot authorize a write or replay', async () => {
    const { deps, drive, write, spaceId, collectionId, input } = await fixture(createMemoryDriveStore);
    const made = await write('saved', named('file'));
    await assert.rejects(drive.mutate(owner, spaceId, { op: 'create', collectionId, ...named('file'),
      idempotencyKey: 'saved', blob: { bytes: 3, sha256: made.sha256, mimeType: 'text/plain' } }), { code: 'FORBIDDEN' });
    const feature = createDriveWrite(deps, async (actor, s, cmd) => {
      assert.ok(Object.isFrozen(cmd.blob));
      await assert.rejects(feature.mutateFile(actor, s, { ...cmd, blob: { ...cmd.blob } }), { code: 'FORBIDDEN' });
      return feature.mutateFile(actor, s, { ...cmd, name: 'different' });
    });
    await assert.rejects(feature.write(owner, spaceId, input('new', named('original'))), { code: 'FORBIDDEN' });
  });

  test('authority precedes ingestion and is checked again after the stream ends', async () => {
    const { drive, store, write, spaceId, input, blobs } = await fixture(createMemoryDriveStore);
    let reads = 0;
    const body = new ReadableStream({ pull(controller) {
      reads++;
      store.revoke(owner.credentialId);
      controller.enqueue(Buffer.from('one'));
      controller.close();
    } }, { highWaterMark: 0 });
    const agent = { kind: 'api-key', credentialId: 'test-ungranted' };
    await assert.rejects(drive.write(agent, spaceId, input('deny', named('file'), 'one', { body })), { code: 'FORBIDDEN' });
    assert.equal(reads, 0);
    await assert.rejects(write('revoked', named('file'), 'one', { body }), { code: 'FORBIDDEN' });
    assert.equal(reads, 1);
    assert.deepEqual((await blobs.list('', 10)).keys, []);
    assert.equal(store.jobs().length, 1);
  });
}
