import assert from 'node:assert/strict';
import test from 'node:test';
import { createDriveDeps } from '../packages/application/dist/index.js';
import { createDriveRead } from '../packages/application/dist/drive/read.js';
import { createManifestWriter } from '../packages/application/dist/drive/manifest.js';
import {
  chunkBytes, collectionId, hash, memoryFixture, mimeType, owner, ownerId, readGrant, stamp,
  uploadSession, writeVersion
} from './dread-blobs.test.js';

const spaceId = 'test-space';
const agent = { kind: 'api-key', credentialId: 'test-reader' };
const writer = { kind: 'api-key', credentialId: 'test-writer' };
const original = Buffer.concat([Buffer.alloc(chunkBytes, 1), Buffer.alloc(chunkBytes, 2), Buffer.alloc(7, 3)]);
const digest = hash(original);
const consume = async body => Buffer.from(await new Response(body).arrayBuffer());

function fixture() {
  const { store, run } = memoryFixture(spaceId, { agents: [
    { credentialId: agent.credentialId, principalId: 'test-agent', access: [readGrant] },
    { credentialId: writer.credentialId, principalId: 'test-writer', access: [{ collectionId, capability: 'files:write' }] }
  ] });
  const objects = new Map();
  const opens = [];
  let readingAuthority = false;
  const blobs = {
    async put(key, body, { bytes, sha256, ifAbsent }) {
      if (ifAbsent && objects.has(key)) throw Object.assign(new Error(), { code: 'STORAGE_PRECONDITION_FAILED' });
      const stored = Buffer.from(body);
      assert.equal(stored.length, bytes);
      assert.equal(hash(stored), sha256);
      objects.set(key, { data: stored, sha256 });
      return { bytes, sha256 };
    },
    async get(key, range) {
      assert.equal(readingAuthority, false, 'storage opens after the authority transaction returns');
      opens.push({ key, range });
      const object = objects.get(key);
      if (!object) return null;
      const { data, sha256 } = object;
      const body = range ? data.subarray(range.start, range.endInclusive + 1) : data;
      let offset = 0;
      return { sha256, bytes: object.bytes ?? data.byteLength, returnedBytes: body.byteLength,
        body: new ReadableStream({
          pull(controller) {
            if (offset === body.byteLength) { controller.close(); return; }
            const part = body.subarray(offset, offset + 393_217);
            offset += part.byteLength;
            controller.enqueue(part);
          }
        }) };
    }
  };
  const deps = createDriveDeps({ store: { ...store, async transaction(scope, work) {
    readingAuthority = true;
    try { return await store.transaction(scope, work); }
    finally { readingAuthority = false; }
  } }, blobs, multipart: {} });
  const service = createDriveRead(deps);
  async function addVerified(data, nodeId = 'test-file', version = 1, withManifest = true) {
    const sha256 = hash(data);
    const builder = createManifestWriter(deps, spaceId);
    for (const part of [data.subarray(0, 17), data.subarray(17, chunkBytes + 29), data.subarray(chunkBytes + 29)])
      await builder.update(part);
    const manifest = withManifest ? await builder.finish(sha256) : null;
    const blob = { spaceId, objectKey: `test-content/${sha256}`, bytes: data.byteLength, sha256,
      storeChecksum: sha256, manifestSha256: manifest?.manifestSha256 ?? null, verifiedAt: stamp };
    objects.set(blob.objectKey, { data: Buffer.from(data), sha256 });
    await run(async tx => {
      await tx.saveBlob(blob);
      if (manifest) await tx.saveManifest(manifest);
    });
    const ref = { collectionId, nodeId };
    await writeVersion(run, { ...ref, version, state: 'verified', bytes: blob.bytes, sha256,
      mimeType, createdBy: ownerId, createdAt: stamp, verifiedAt: stamp, sessionId: null }, version);
    return { ref, blob, manifest };
  }
  return { store, run, deps, service, objects, opens, addVerified };
}

test('Drive applies single-range rules and leaves HEAD and 416 bodyless', async () => {
  const { service, opens, addVerified } = fixture();
  const { ref, blob, manifest } = await addVerified(original);
  const etag = `"${digest}"`;
  const size = original.byteLength;
  for (const [range, ifRange, status, start, endInclusive] of [
    [undefined, undefined, 200], ['bytes=0-0', undefined, 206, 0, 0],
    [`bytes=${size - 5}-`, undefined, 206, size - 5, size - 1], ['bytes=-5', undefined, 206, size - 5, size - 1],
    [`bytes=${size}-`, undefined, 416], ['bytes=9007199254740993-', undefined, 416],
    ['bytes=0-0,2-3', undefined, 200], ['bytes=nope', undefined, 200],
    ['bytes=0-0', etag, 206, 0, 0], ['bytes=0-0', '"stale"', 200],
    ['bytes=0-0', `W/${etag}`, 200], [`bytes=${size}-`, '"stale"', 200]
  ]) {
    const startCount = opens.length;
    const head = await service.read(agent, spaceId, ref, { range, ifRange, head: true });
    const actual = await service.read(agent, spaceId, ref, { range, ifRange });
    const expectedRange = status === 206 ? { start, endInclusive } : null;
    assert.deepEqual(head, { status, bytes: size, sha256: digest, mimeType, revision: 1, version: 1, range: expectedRange });
    const { body, ...metadata } = actual;
    assert.deepEqual(metadata, head);
    const calls = opens.slice(startCount);
    if (status === 416) {
      assert.equal(body, undefined);
      assert.deepEqual(calls, []);
    } else {
      assert.deepEqual(await consume(body), expectedRange ? original.subarray(start, endInclusive + 1) : original);
      const covering = expectedRange && { start: Math.floor(start / chunkBytes) * chunkBytes,
        endInclusive: Math.min(size, (Math.floor(endInclusive / chunkBytes) + 1) * chunkBytes) - 1 };
      assert.deepEqual(calls, covering
        ? [{ key: manifest.objectKey, range: undefined }, { key: blob.objectKey, range: covering }]
        : [{ key: blob.objectKey, range: undefined }]);
    }
  }
});

test('manifest checks the actual side object and every covering chunk before releasing its bytes', async () => {
  const { service, objects, addVerified } = fixture();
  const { ref, blob, manifest } = await addVerified(original);
  const side = objects.get(manifest.objectKey);
  assert.equal(manifest.chunkCount, 3);
  assert.deepEqual(side.data, Buffer.concat([original.subarray(0, chunkBytes), original.subarray(chunkBytes, 2 * chunkBytes),
    original.subarray(2 * chunkBytes)].map(chunk => Buffer.from(hash(chunk), 'hex'))));
  const content = objects.get(blob.objectKey);
  const read = range => service.read(owner, spaceId, ref, { range });
  const cross = await read(`bytes=${chunkBytes - 2}-${chunkBytes + 1}`);
  assert.deepEqual(await consume(cross.body), Buffer.from([1, 1, 2, 2]));
  for (const offset of [0, chunkBytes - 1]) {
    content.data[offset] ^= 1;
    const result = await read('bytes=0-0');
    await assert.rejects(result.body.getReader().read(), { code: 'DIGEST_MISMATCH' });
    content.data[offset] ^= 1;
  }
  content.data[chunkBytes + 11] ^= 1;
  assert.deepEqual(await consume((await read('bytes=0-0')).body), Buffer.from([1]));
  const whole = (await read()).body.getReader();
  assert.equal((await whole.read()).done, false);
  await assert.rejects(async () => { while (!(await whole.read()).done) {} }, { code: 'DIGEST_MISMATCH' });
  side.data[0] ^= 1;
  await assert.rejects(read('bytes=0-0'), { code: 'DIGEST_MISMATCH' });
  side.data[0] ^= 1;
  content.bytes = blob.bytes + 1;
  await assert.rejects(read('bytes=0-0'), { code: 'DIGEST_MISMATCH' });
  await assert.rejects(read(), { code: 'DIGEST_MISMATCH' });
  delete content.bytes;
  content.sha256 = hash('unexpected');
  await assert.rejects(read('bytes=0-0'), { code: 'DIGEST_MISMATCH' });
  await assert.rejects(read(), { code: 'DIGEST_MISMATCH' });
});

test('empty and retried manifests preserve digest identity', async () => {
  const { deps, objects, service, addVerified } = fixture();
  const { ref, manifest } = await addVerified(Buffer.alloc(0));
  assert.equal(manifest.chunkCount, 0);
  assert.equal(manifest.manifestSha256, hash(''));
  assert.equal(objects.get(manifest.objectKey).data.byteLength, 0);
  assert.deepEqual(await createManifestWriter(deps, spaceId).finish(hash('')), manifest);
  const result = await service.read(agent, spaceId, ref, { range: 'bytes=-5' });
  assert.equal(result.status, 200);
  assert.equal((await consume(result.body)).byteLength, 0);
  assert.equal((await service.read(agent, spaceId, ref, { range: 'bytes=0-0' })).status, 416);
  const missing = await addVerified(Buffer.from('no manifest'), 'test-missing', 1, false);
  await assert.rejects(service.read(owner, spaceId, missing.ref, { range: 'bytes=0-0' }), { code: 'DIGEST_MISMATCH' });
  assert.equal((await consume((await service.read(owner, spaceId, missing.ref, {})).body)).toString(), 'no manifest');
});

test('reads authorize before any storage call, even with a known digest and valid range', async () => {
  const { service, store, opens, addVerified } = fixture();
  const { ref } = await addVerified(original);
  const options = { range: 'bytes=0-0', ifRange: `"${digest}"` };
  await assert.rejects(service.read(writer, spaceId, ref, options), { code: 'FORBIDDEN' });
  await assert.rejects(service.versions(writer, spaceId, ref, 'test-cursor'), { code: 'FORBIDDEN' });
  await assert.rejects(service.read(agent, 'test-other-space', ref, options), { code: 'FORBIDDEN' });
  await assert.rejects(service.read(agent, spaceId, { ...ref, nodeId: digest }, options), { code: 'NOT_FOUND' });
  store.revoke(agent.credentialId);
  await assert.rejects(service.read(agent, spaceId, ref, options), { code: 'FORBIDDEN' });
  assert.deepEqual(opens, []);
});

test('default reads pin the verified version, while explicit and unavailable heads report their state', async () => {
  const { service, run, opens, addVerified } = fixture();
  const { ref } = await addVerified(Buffer.from('first'));
  const make = (node, version, state, sha256, sessionId) => ({ ...node, version, state, sha256, sessionId,
    bytes: 1, mimeType, createdBy: ownerId, createdAt: stamp, verifiedAt: null });
  async function pending(node, version, verifiedVersion) {
    const sessionId = node.nodeId + '-upload';
    const target = verifiedVersion === null ? { parentId: null, name: node.nodeId } :
      { nodeId: node.nodeId, expectedRevision: verifiedVersion };
    const session = uploadSession({ collectionId, sessionId }, { target });
    const open = { ...session, state: 'open', fence: 2, providerUploadId: 'test-provider' };
    const completing = { ...open, state: 'completing', fence: 3 };
    const part = { sessionId, partNumber: 1, bytes: 1, sha256: session.sha256, actualSha256: null,
      etag: null, state: 'writing', attemptFence: 1,
      leaseUntil: '9999-01-01T00:00:00.000Z' };
    await run(async tx => {
      await tx.saveSession(session, null);
      await tx.saveSession(open, 1);
      await tx.savePart(part, 2, null);
      await tx.savePart({ ...part, state: 'accepted', actualSha256: part.sha256, etag: 'test-etag' }, 2, 1);
      await tx.saveSession(completing, 2);
    });
    await writeVersion(run, make(node, version, 'pending', session.sha256, sessionId), verifiedVersion, version, async tx => {
      await tx.saveSession({ ...completing, result: { ...node, version }, state: 'pending', fence: 4 }, 3);
      await tx.enqueue({ name: 'drive.verify', sessionId });
    });
  }
  await pending(ref, 2, 1);
  const fresh = { ...ref, nodeId: 'test-pending-file' };
  await pending(fresh, 1, null);
  const failed = { ...ref, nodeId: 'test-failed-file' };
  await writeVersion(run, make(failed, 1, 'failed', hash('failed'), null), null);
  const { ref: failedHead } = await addVerified(Buffer.from('still verified'), 'test-failed-head');
  await writeVersion(run, make(failedHead, 2, 'failed', hash('failed'), null), 1);
  const read = (node, options = {}) => service.read(agent, spaceId, node, options);
  const unavailable = version => ({ code: 'VERSION_PENDING', details: { version, retryAfterSeconds: 5 } });
  await assert.rejects(read(ref, { version: 2 }), unavailable(2));
  await assert.rejects(read(fresh), unavailable(1));
  await assert.rejects(read(failed), { code: 'VERSION_FAILED', details: { version: 1 } });
  await assert.rejects(read(failed, { version: 1 }), { code: 'VERSION_FAILED', details: { version: 1 } });
  await assert.rejects(read(failedHead, { version: 2 }), { code: 'VERSION_FAILED', details: { version: 2 } });
  await assert.rejects(read(ref, { version: 3 }), { code: 'NOT_FOUND' });
  await assert.rejects(read(ref, { version: 0 }), { code: 'INVALID_ARGUMENT' });
  assert.deepEqual(opens, []);
  assert.equal((await consume((await read(failedHead)).body)).toString(), 'still verified');
  for (const options of [{}, { version: 1 }]) {
    const result = await read(ref, options);
    assert.equal(result.version, 1);
    assert.equal(result.revision, 2);
    assert.equal((await consume(result.body)).toString(), 'first');
  }
  const page = await service.versions(agent, spaceId, ref);
  assert.deepEqual(page.items.map(v => [v.version, v.state, 'sessionId' in v]), [[2, 'pending', false], [1, 'verified', false]]);
  assert.equal(page.nextCursor, null);
});
