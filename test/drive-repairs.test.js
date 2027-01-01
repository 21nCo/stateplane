import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { createDriveDeps, createDriveServices, TransportFailure } from '../packages/application/dist/index.js';
import { verifyUpload } from '../packages/application/dist/drive/verify.js';
import { createMemoryMultipart, MemoryBlobStore } from '../packages/storage/dist/index.js';
import { createMemoryDriveStore } from '../packages/testing/dist/index.js';
import { localDatabaseUrl } from '../scripts/local-db-url.mjs';

const spaceId = 'test-space', ownerId = 'test-owner', collectionId = 'test-drive';
const owner = { kind: 'session', credentialId: 'test-session', userPrincipalId: ownerId };
const agent = { kind: 'api-key', credentialId: 'test-agent' };
const at = { collectionId, parentId: null };
const data = new TextEncoder().encode('content');
const sha256 = createHash('sha256').update(data).digest('hex');

function setup() {
  const stamp = new Date(0).toISOString();
  const access = ['files:read', 'files:write'].map(capability => ({ collectionId, capability }));
  const store = createMemoryDriveStore({ spaceId, ownerId,
    roots: [{ collectionId, name: 'Drive', reserved: false, revision: 1, createdAt: stamp, updatedAt: stamp, deletedAt: null }],
    agents: [{ credentialId: agent.credentialId, principalId: 'test-principal', access }] });
  const blobs = new MemoryBlobStore();
  const multipart = { ...createMemoryMultipart(blobs) };
  const options = { store, blobs, multipart };
  const drive = createDriveServices(createDriveDeps(options));
  const open = (key = 'test-open') => drive.driveUploads.open(agent, spaceId, { collectionId, bytes: data.length, sha256,
    mimeType: 'text/plain', idempotencyKey: key, target: { parentId: null, name: 'file' } });
  return { store, blobs, multipart, options, drive, open };
}

test('a lock taken after an upload was completed does not stop its verification', async () => {
  const { store, options, drive, open } = setup();
  const { sessionId } = await open();
  await drive.driveUploads.part(agent, spaceId, { collectionId, sessionId, idempotencyKey: 'test-part',
    part: { partNumber: 1, bytes: data.length, sha256 }, body: new Blob([data]).stream() });
  const { nodeId } = await drive.driveUploads.complete(agent, spaceId, { collectionId, sessionId, idempotencyKey: 'test-complete' });
  const lock = await drive.driveLocks.acquire(owner, spaceId, { collectionId, nodeId });
  const deps = createDriveDeps({ ...options, verification: { spaceId, collectionId, credential: agent, placementGeneration: 1 } });
  const { fence } = await store.transaction({ credential: agent, spaceId, deadline: Date.now() + 5000, mode: 'read',
    access: [{ collectionId, capability: 'files:write' }] }, tx => tx.session(sessionId));
  await verifyUpload(deps, sessionId, fence, AbortSignal.timeout(5000));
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
