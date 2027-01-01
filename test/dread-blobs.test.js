import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import {
  appendDriveEvent, appendDriveHistory, withDriveMutation
} from '../packages/application/dist/index.js';
import { createMemoryDriveStore } from '../packages/testing/dist/index.js';

export const ownerId = 'test-owner';
export const owner = { kind: 'session', credentialId: 'test-session', userPrincipalId: ownerId };
export const collectionId = 'test-drive';
export const now = Date.now;
export const stamp = new Date(now()).toISOString();
export const chunkBytes = 1024 ** 2;
export const mimeType = 'application/octet-stream';
export const hash = value => createHash('sha256').update(value).digest('hex');
export const testRoot = { collectionId, name: 'Drive', reserved: false, revision: 1,
  createdAt: stamp, updatedAt: stamp, deletedAt: null };
export const readGrant = { collectionId, capability: 'files:read' };
const writeGrant = { collectionId, capability: 'files:write' };

export function memoryFixture(spaceId, options = {}) {
  const store = createMemoryDriveStore({ spaceId, ownerId, roots: [testRoot], ...options });
  const run = fn => store.transaction({ credential: owner, spaceId, mode: 'write',
    access: [writeGrant], deadline: now() + 30_000 }, fn);
  return { store, run };
}

export function writeVersion(run, version, verifiedVersion, revision = version.version, actions = async () => {}) {
  const { collectionId, nodeId, sha256, bytes, state, mimeType } = version;
  const operation = revision === 1 ? 'create' : 'write';
  const idempotencyKey = `${nodeId}-${revision}`;
  const intent = { operation, idempotencyKey, sourceCollectionId: collectionId, destinationCollectionId: null,
    requestDigest: hash(idempotencyKey) };
  return run(tx => withDriveMutation(tx, intent, async () => {
    const beforeRevision = revision === 1 ? null : revision - 1;
    const image = { collectionId, nodeId, sha256, bytes, mimeType, state, revision, parentId: null,
      name: nodeId, kind: 'file', headVersion: version.version, verifiedVersion,
      createdAt: stamp, updatedAt: stamp, deletedAt: null };
    await tx.saveNode(image, beforeRevision);
    await tx.appendVersion(version);
    await actions(tx);
    await appendDriveHistory(tx, image, idempotencyKey);
    await appendDriveEvent(tx, { eventId: idempotencyKey, collectionId, nodeId, revision, operation,
      oldParentId: null, newParentId: null, oldName: beforeRevision ? nodeId : null, newName: nodeId });
    return { collectionId, nodeId, revision, beforeRevision, version: version.version, sha256 };
  }));
}

export function uploadSession(ref, overrides = {}) {
  return { ...ref, principalId: ownerId, credentialId: owner.credentialId, policyVersion: 1, placementGeneration: 1,
    target: { parentId: null, name: ref.sessionId }, bytes: 1, partBytes: 5 * chunkBytes, partCount: 1,
    sha256: hash(ref.sessionId), mimeType, state: 'opening', providerUploadId: null,
    stagingKey: ref.sessionId + '-staging', result: null, lockDigest: null, fence: 1, attempts: 0,
    failureCode: null, cleanedAt: null, updatedAt: stamp, expiresAt: new Date(now() + 60_000).toISOString(),
    idempotencyKey: ref.sessionId, requestDigest: hash(ref.sessionId), ...overrides };
}

export const exportKey = spaceId => `${spaceId}/exported-content`;

export async function blobCases({ spaceId, otherSpaceId, run, runOther, linkVersion, linkSession, linkScratch, linkExport }) {
  const blob = { spaceId, sha256: hash('content'), objectKey: `${spaceId}/content`, bytes: 2,
    storeChecksum: null, manifestSha256: null, verifiedAt: stamp };
  await run(tx => tx.saveBlob(blob));
  await run(tx => tx.saveBlob({ ...blob, storeChecksum: blob.sha256, verifiedAt: new Date().toISOString() }));
  assert.deepEqual(await run(tx => tx.blob(blob.sha256)), blob);
  for (const change of [{ bytes: -1 }, { bytes: Number.MAX_SAFE_INTEGER + 1 }, { bytes: 3 },
    { storeChecksum: hash('wrong') }, { objectKey: 'test-other-key' }, { sha256: hash('other-content') },
    { manifestSha256: hash('manifest') }]) {
    await assert.rejects(run(tx => tx.saveBlob({ ...blob, ...change })), { code: 'DIGEST_MISMATCH' });
  }
  await assert.rejects(run(tx => tx.saveBlob({ ...blob, spaceId: otherSpaceId })), { code: 'FORBIDDEN' });
  assert.equal(await runOther(tx => tx.blob(blob.sha256)), null);
  const other = { ...blob, spaceId: otherSpaceId, objectKey: `${otherSpaceId}/content` };
  await runOther(tx => tx.saveBlob(other));
  assert.deepEqual(await runOther(tx => tx.blob(blob.sha256)), other);

  assert.equal(await run(tx => tx.referenced(blob.objectKey)), false);
  const version = { collectionId, nodeId: 'test-file', version: 1, sha256: blob.sha256, bytes: blob.bytes,
    mimeType, state: 'verified', createdBy: ownerId, createdAt: stamp, verifiedAt: stamp, sessionId: null };
  await linkVersion(version);
  assert.equal(await run(tx => tx.referenced(blob.objectKey)), true);
  assert.equal(await runOther(tx => tx.referenced(blob.objectKey)), false);
  assert.equal(await runOther(tx => tx.referenced(other.objectKey)), false);

  const withManifest = { ...blob, sha256: hash('empty-content'), bytes: 0,
    objectKey: `${spaceId}/empty-content`, manifestSha256: hash('') };
  const manifest = { spaceId, sha256: withManifest.sha256, manifestSha256: withManifest.manifestSha256,
    objectKey: `${spaceId}/manifest`, chunkBytes, chunkCount: 0 };
  await assert.rejects(run(tx => tx.saveManifest(manifest)), { code: 'DIGEST_MISMATCH' });
  await run(async tx => { await tx.saveBlob(withManifest); await tx.saveManifest(manifest); });
  await run(tx => tx.saveManifest(manifest));
  assert.deepEqual(await run(tx => tx.manifest(manifest.sha256)), manifest);
  for (const change of [{ chunkCount: 1 }, { chunkBytes: 1 }, { objectKey: 'test-manifest-key' },
    { manifestSha256: hash('wrong-manifest') }]) {
    await assert.rejects(run(tx => tx.saveManifest({ ...manifest, ...change })), { code: 'DIGEST_MISMATCH' });
  }
  await assert.rejects(run(tx => tx.saveManifest({ ...manifest, spaceId: otherSpaceId })), { code: 'FORBIDDEN' });
  assert.equal(await runOther(tx => tx.manifest(manifest.sha256)), null);
  assert.equal(await run(tx => tx.referenced(withManifest.objectKey)), true);
  assert.equal(await run(tx => tx.referenced(manifest.objectKey)), true);

  const exported = { ...blob, sha256: hash('exported-content'), objectKey: exportKey(spaceId) };
  await run(tx => tx.saveBlob(exported));
  await linkExport(exported);
  assert.equal(await run(tx => tx.referenced(exported.objectKey)), true);
  assert.equal(await runOther(tx => tx.referenced(exported.objectKey)), false);

  const session = uploadSession({ collectionId, sessionId: `${spaceId}-upload` });
  await linkSession(session);
  const scratch = { collectionId, parentId: null, nameKey: '.DS_Store', bytes: 1, credentialId: owner.credentialId,
    expiresAt: session.expiresAt, objectKey: `${spaceId}/scratch` };
  await linkScratch(scratch);
  for (const objectKey of [session.stagingKey, scratch.objectKey]) {
    assert.equal(await run(tx => tx.referenced(objectKey)), true);
    assert.equal(await runOther(tx => tx.referenced(objectKey)), false);
  }
  assert.equal(await run(tx => tx.referenced('test-unregistered')), false);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  test('memory blobs deduplicate within a space and protect each kind of reference', async () => {
    const spaceId = 'test-space';
    const otherSpaceId = 'test-other-space';
    const { run } = memoryFixture(spaceId, { pins: [exportKey(spaceId)] });
    await blobCases({ spaceId, otherSpaceId, run, runOther: memoryFixture(otherSpaceId).run,
      linkVersion: version => writeVersion(run, version, version.version),
      linkSession: session => run(tx => tx.saveSession(session, null)),
      linkScratch: entry => run(tx => tx.saveScratch(entry, entry)),
      linkExport: async () => {} });
  });
}
