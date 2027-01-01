import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { createDriveDeps, driveDigest, withDriveMutation } from '../packages/application/dist/index.js';
import { createDriveGrep } from '../packages/application/dist/drive/grep.js';

export const ownerId = 'test-owner';
export const owner = { kind: 'session', credentialId: 'test-owner-session', userPrincipalId: ownerId };
export const agent = { kind: 'api-key', credentialId: 'test-reader' };
export const principalId = 'test-agent';
export const collectionId = 'searchable';
const privateId = 'private';
const timestamp = new Date(0).toISOString();
export const roots = [collectionId, privateId].map(id => ({
  collectionId: id, name: id, reserved: false, revision: 1, createdAt: timestamp, updatedAt: timestamp, deletedAt: null
}));
const initial = {
  revision: 1, createdAt: timestamp, updatedAt: timestamp, deletedAt: null
};
const encoder = new TextEncoder();

async function mutation(tx, node, operation, update) {
  const { collectionId, nodeId, revision, name, parentId, headVersion, sha256 } = node;
  const eventId = `test-event-${nodeId}-${revision}`;
  const beforeRevision = revision === 1 ? null : revision - 1;
  return withDriveMutation(tx, {
    operation, sourceCollectionId: collectionId, destinationCollectionId: null,
    idempotencyKey: eventId, requestDigest: await driveDigest(node)
  }, async () => {
    await update(beforeRevision);
    await tx.appendEvent({ eventId, collectionId, nodeId, revision, operation,
      oldParentId: beforeRevision ? parentId : null, oldName: beforeRevision ? name : null,
      newParentId: node.deletedAt ? null : parentId, newName: node.deletedAt ? null : name });
    await tx.appendHistory({ eventId, snapshot: node, recordedAt: timestamp });
    return { collectionId, nodeId, beforeRevision, revision, version: headVersion, sha256 };
  });
}

export async function seed(store, spaceId, extraFile) {
  const fixture = new Map();
  const run = (collectionId, work) => store.transaction({ credential: owner, spaceId, mode: 'replay',
    deadline: Date.now() + 30_000, access: [{ collectionId, capability: 'files:write' }] }, work);

  async function file(tx, id, name, parentId, data, mimeType = 'text/plain', removed = false) {
    const bytes = typeof data === 'string' ? encoder.encode(data) : data;
    const sha256 = createHash('sha256').update(bytes).digest('hex');
    const node = { ...initial, collectionId: tx.scope.access[0].collectionId, nodeId: id, name, parentId,
      kind: 'file', state: 'verified', headVersion: 1, verifiedVersion: 1, mimeType, sha256, bytes: bytes.length };
    await mutation(tx, node, 'create', async before => {
      await tx.saveBlob({ spaceId, sha256, bytes: bytes.length, objectKey: spaceId + '/' + sha256,
        storeChecksum: null, manifestSha256: null, verifiedAt: timestamp });
      await tx.saveNode(node, before);
      await version(tx, node, null);
    });
    if (removed) await remove(tx, node);
    fixture.set(id, { node, bytes });
    return node;
  }

  function version(tx, node, sessionId) {
    const { collectionId, nodeId, headVersion, sha256, bytes, mimeType, state } = node;
    return tx.appendVersion({ collectionId, nodeId, version: headVersion, sha256, bytes, mimeType,
      state, sessionId, createdBy: ownerId, createdAt: timestamp, verifiedAt: state === 'verified' ? timestamp : null });
  }

  function remove(tx, node) {
    const deleted = { ...node, revision: 2, deletedAt: timestamp };
    return mutation(tx, deleted, 'delete', before => tx.saveNode(deleted, before));
  }

  async function unverified(tx, node) {
    const sessionId = 'test-upload-' + node.nodeId;
    const { sha256, bytes, mimeType } = node;
    const opening = {
      collectionId, sessionId, principalId: ownerId, credentialId: owner.credentialId,
      placementGeneration: tx.scope.placementGeneration, policyVersion: tx.scope.policyVersion,
      target: { nodeId: node.nodeId, expectedRevision: 1 }, sha256, bytes, mimeType,
      partBytes: 5 * 1024 ** 2, partCount: 1, stagingKey: spaceId + '/' + sessionId, providerUploadId: null,
      expiresAt: new Date(Date.now() + 60_000).toISOString(), updatedAt: timestamp, state: 'opening',
      fence: 1, result: null, idempotencyKey: sessionId, requestDigest: sha256,
      lockDigest: null, attempts: 0, failureCode: null, cleanedAt: null
    };
    await tx.saveSession(opening, null);
    const open = { ...opening, state: 'open', fence: 2, providerUploadId: 'test-provider-upload' };
    await tx.saveSession(open, 1);
    const part = { sessionId, partNumber: 1, sha256, bytes, actualSha256: null, etag: null, attemptFence: 1, state: 'writing',
      leaseUntil: '9999-01-01T00:00:00.000Z' };
    await tx.savePart(part, 2, null);
    await tx.savePart({ ...part, state: 'accepted', actualSha256: sha256, etag: 'test-etag' }, 2, 1);
    await tx.saveSession({ ...open, state: 'completing', fence: 3 }, 2);
    const pending = { ...open, state: 'pending', fence: 4, result: { collectionId, nodeId: node.nodeId, version: 2 } };
    const image = { ...node, revision: 2, state: 'pending', headVersion: 2 };
    await mutation(tx, image, 'write', async before => {
      await tx.saveNode(image, before);
      await version(tx, image, sessionId);
      await tx.saveSession(pending, 3);
      await tx.enqueue({ name: 'drive.verify', sessionId });
    });
    return { image, pending };
  }

  let failure;
  await run(collectionId, async tx => {
    const folder = async name => {
      const node = { ...initial, collectionId, nodeId: name, name, parentId: null, kind: 'folder',
        state: 'folder', bytes: null, sha256: null, mimeType: null, headVersion: null, verifiedVersion: null };
      await mutation(tx, node, 'mkdir', before => tx.saveNode(node, before));
      return node;
    };
    await folder('a');
    await file(tx, 'first', 'a.txt', null, 'plain\r\nHIT 😀😀\r\n');
    await file(tx, 'inner', 'inner', 'a', '{"label":"hit"}', 'application/json');
    const hidden = await folder('hidden');
    await file(tx, 'hidden-child', 'child', 'hidden', 'HIT');
    await remove(tx, hidden);
    await file(tx, 'deleted', 'deleted.txt', null, 'HIT', 'text/plain', true);
    await file(tx, 'wrong-mime', 'mime', null, 'HIT', 'application/pdf');
    await file(tx, 'bad-utf8', 'binary', null, Uint8Array.of(0xc3, 0x28));
    await file(tx, 'nul', 'nul', null, Uint8Array.of(72, 0, 73, 84));
    await file(tx, 'large', 'large', null, 'HIT'.repeat(22));
    await unverified(tx, await file(tx, 'pending', 'pending', null, 'HIT'));
    failure = await unverified(tx, await file(tx, 'failed', 'failed', null, 'HIT'));
    if (extraFile) {
      await folder('slow-folder');
      await file(tx, 'slow', 'slow', 'slow-folder', extraFile);
    }
  });
  await run(collectionId, async tx => {
    const { image, pending } = failure;
    const failed = { ...image, revision: 3, state: 'failed' };
    await mutation(tx, failed, 'fail', async before => {
      await tx.finishVersion(image, 2, pending.sessionId, 4, 'failed');
      await tx.saveNode(failed, before);
      await tx.saveSession({ ...pending, state: 'failed', fence: 5, failureCode: 'DIGEST_MISMATCH' }, 4);
    });
  });
  await run(privateId, tx => file(tx, 'unauthorized', 'unauthorized', null, 'HIT'));
  return fixture;
}

function setup(store, spaceId, fixture, readAuthorized) {
  const opened = [];
  const read = async (credential, requestedSpace, ref, options) => {
    assert.deepEqual(credential, agent);
    assert.equal(requestedSpace, spaceId);
    assert.equal(ref.collectionId, collectionId);
    assert.deepEqual(options, { version: 1 });
    assert.ok(['first', 'inner', 'bad-utf8', 'nul', 'slow'].includes(ref.nodeId), ref.nodeId);
    opened.push(ref.nodeId);
    if (readAuthorized) return readAuthorized(credential, requestedSpace, ref, options);
    const { node, bytes } = fixture.get(ref.nodeId);
    let index = 0;
    const body = new ReadableStream({
      pull(controller) {
        if (index === bytes.length) controller.close();
        else {
          controller.enqueue(bytes.subarray(index, index + 2));
          index += Math.min(2, bytes.length - index);
        }
      }
    });
    return { ...node, status: 200, range: null, version: 1, body };
  };
  function scan(input = {}, bounds = {}, overrideRead = read, deps = {}) {
    const grep = createDriveGrep(createDriveDeps({ store, blobs: {}, multipart: {},
      grepBounds: { fileBytes: 64, ...bounds }, ...deps }), overrideRead);
    return grep(agent, spaceId, { collectionId, parentId: null, mode: 'literal', pattern: 'HIT', ...input });
  }
  return { scan, opened, read };
}

export async function checkGrep(store, spaceId, fixture, readAuthorized) {
  const { scan, opened } = setup(store, spaceId, fixture, readAuthorized);
  const result = await scan({ ignoreCase: true });
  assert.deepEqual(result, { complete: true, skipped: 6, matches: [
    { collectionId, nodeId: 'first', path: 'a.txt', line: 2, version: 1, excerpt: 'HIT 😀😀' },
    { collectionId, nodeId: 'inner', path: 'a/inner', line: 1, version: 1, excerpt: '{"label":"hit"}' }
  ] });
  assert.deepEqual(opened, ['first', 'inner', 'bad-utf8', 'nul']);
  opened.length = 0;
  assert.deepEqual((await scan({ parentId: 'a', ignoreCase: true })).matches.map(m => m.path), ['a/inner']);
  opened.length = 0;
  await assert.rejects(scan({ parentId: 'hidden' }), { code: 'NOT_FOUND' });
  await assert.rejects(scan({ collectionId: privateId }), { code: 'NOT_FOUND' });
  assert.deepEqual(opened, []);

  const capped = await scan({ ignoreCase: true }, { matches: 1, excerptBytes: 9 });
  assert.equal(capped.complete, false);
  assert.equal(capped.matches[0].excerpt, 'HIT 😀');
  assert.deepEqual(opened.splice(0), ['first']);

  const fileCapped = await scan({ ignoreCase: true }, { files: 3 });
  assert.equal(fileCapped.complete, false);
  assert.equal(fileCapped.skipped, 1);
  assert.deepEqual(opened.splice(0), ['first', 'inner', 'bad-utf8']);

  const size = fixture.get('first').bytes.length;
  assert.deepEqual(await scan({}, { bytes: size - 1 }), { matches: [], skipped: 0, complete: false });
  assert.deepEqual(opened, []);
  assert.equal((await scan({}, { bytes: size })).complete, false);
  assert.deepEqual(opened.splice(0), ['first']);

  assert.deepEqual((await scan({ mode: 'regex', pattern: '^hit [😀]+$', multiline: true, ignoreCase: true }))
    .matches.map(m => [m.path, m.line]), [['a.txt', 2]]);
  assert.deepEqual((await scan({ mode: 'regex', pattern: '^hit [😀]+$', ignoreCase: true })).matches, []);
  assert.deepEqual((await scan({ parentId: 'a', mode: 'regex', pattern: 'x?' })).matches.map(m => m.line), [1]);
  for (const pattern of ['(a+)+$', 'a++', '([a-z])', 'a|b', 'x{2}', '\\1', '[z-a]', '[a-', '😀'.repeat(257)]) {
    await assert.rejects(scan({ mode: 'regex', pattern }), { code: 'INVALID_ARGUMENT' });
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { createMemoryDriveStore } = await import('../packages/testing/dist/index.js');
  const memory = spaceId => createMemoryDriveStore({ spaceId, ownerId, roots, agents: [{
    credentialId: agent.credentialId, principalId, access: [{ collectionId, capability: 'files:read' }]
  }] });

  test('grep semantics and budgets on the memory Drive store', { timeout: 10_000 }, async () => {
    const spaceId = 'test-grep';
    const store = memory(spaceId);
    await checkGrep(store, spaceId, await seed(store, spaceId));
  });

  test('grep expires during matching and bounds blocked and late content reads', { timeout: 5_000 }, async () => {
    const spaceId = 'test-grep-deadline';
    const store = memory(spaceId);
    const fixture = await seed(store, spaceId, 'a'.repeat(500_000));
    const { scan, read } = setup(store, spaceId, fixture);

    let clock = Date.now();
    let yielded = false;
    const start = clock;
    const search = await scan({ parentId: 'slow-folder', mode: 'regex', pattern: '^' + 'a*'.repeat(120) + 'b$' },
      { fileBytes: 1_000_000, timeoutMs: 1_000 }, async (...args) => {
        assert.equal(args[2].nodeId, 'slow');
        const { node, bytes } = fixture.get('slow');
        setTimeout(() => { yielded = true; clock = start + 1_000; }, 0);
        const body = new ReadableStream({
          start(controller) { controller.enqueue(bytes); controller.close(); }
        });
        return { ...node, status: 200, range: null, version: 1, body };
      }, { now: () => clock });
    assert.equal(yielded, true);
    assert.equal(search.complete, false);
    assert.deepEqual(search.matches, []);

    let streamCancelled = false;
    const stalled = await scan({}, { timeoutMs: 400 }, async (...args) => {
      const content = await read(...args);
      if (args[2].nodeId === 'first') return content;
      await content.body.cancel();
      return { ...content, body: new ReadableStream({ cancel() { streamCancelled = true; } }) };
    });
    assert.equal(stalled.complete, false);
    assert.equal(stalled.skipped, 0);
    assert.deepEqual(stalled.matches.map(match => match.path), ['a.txt']);
    assert.equal(streamCancelled, true);

    const abort = new AbortController();
    let cancelBody;
    const cancelled = new Promise(resolve => { cancelBody = resolve; });
    let finishRead;
    let entered;
    const opening = new Promise(resolve => { entered = resolve; });
    const pending = scan({}, {}, () => {
      entered();
      return new Promise(resolve => { finishRead = resolve; });
    }, { signal: abort.signal });
    await opening;
    abort.abort();
    assert.deepEqual(await pending, { matches: [], skipped: 0, complete: false });
    finishRead({ body: new ReadableStream({ cancel: cancelBody }) });
    await cancelled;
  });

  test('grep publishes no excerpt from a body that fails its verified read', { timeout: 5_000 }, async () => {
    const spaceId = 'test-grep-integrity';
    const store = memory(spaceId);
    const fixture = await seed(store, spaceId);
    const { scan, read } = setup(store, spaceId, fixture);
    await assert.rejects(scan({}, {}, async (...args) => {
      const content = await read(...args);
      await content.body.cancel();
      return { ...content, body: new Blob(['HIT']).stream() };
    }), { code: 'DIGEST_MISMATCH' });
  });
}
