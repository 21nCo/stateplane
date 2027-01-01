import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { BlobWriteError, createDriveDeps, createDriveServices, driveTokenDigest } from '../packages/application/dist/index.js';
import { createMemoryDriveStore } from '../packages/testing/dist/index.js';

export const spaceId = 'test-lock-space';
export const collectionId = 'test-drive';
export const owner = { kind: 'session', userPrincipalId: 'test-owner', credentialId: 'test-session' };
export const agent = { kind: 'api-key', credentialId: 'test-agent' };
const parent = { collectionId, parentId: null };
const read = { collectionId, capability: 'files:read' };
const write = { collectionId, capability: 'files:write' };
const stream = text => new Blob([text]).stream();

function storage() {
  const objects = new Map();
  return {
    objects, reads: 0,
    async put(key, body, { bytes }) {
      const data = await new Response(body).arrayBuffer();
      if (data.byteLength !== bytes) throw new BlobWriteError('length');
      assert.equal(objects.has(key), false);
      objects.set(key, data);
      return { bytes, sha256: createHash('sha256').update(new Uint8Array(data)).digest('hex') };
    },
    async get(key) {
      this.reads++;
      const data = objects.get(key);
      return data ? { bytes: data.byteLength, returnedBytes: data.byteLength, body: new Blob([data]).stream() } : null;
    }
  };
}

function services(store, now, blobs) {
  let serial = 0;
  return createDriveServices(createDriveDeps({ store, now, blobs, multipart: {}, bounds: { scratchBytes: 4 },
    id: () => 'test-id-' + ++serial, token: () => 'test-lock-' + ++serial }));
}

async function denied(promise) {
  await assert.rejects(promise, error => {
    assert.equal(error.code, 'LOCKED');
    assert.equal(error.message, 'LOCKED');
    for (const field of ['details', 'credentialId', 'tokenDigest', 'lockToken', 'expiresAt'])
      assert.equal(error[field], undefined);
    return true;
  });
}

// Run this same sequence against both stores, with the expiry clock controlled by the fixture.
export async function lockCases(t, store, now, expire) {
  const blobs = storage();
  const drive = services(store, now, blobs);
  const { driveLocks: locks, scratch } = drive;
  const run = (fn, credential = owner) => store.transaction({
    spaceId, credential, access: [write, read], mode: 'write', deadline: now() + 30_000
  }, fn);
  const path = { ...parent, nameKey: 'Café' };
  const alias = { ...parent, nameKey: ' Cafe\u0301 ' };

  await t.test('credential-private scratch is bounded and invisible in listings and changes', async () => {
    const name = { ...parent, nameKey: '._Café' };
    const get = async (actor, target = name) => {
      const entry = await scratch.get(actor, spaceId, target);
      return entry && new Response(entry.body).text();
    };
    const put = (actor, text, length = text.length, target = name) =>
      scratch.put(actor, spaceId, target, length, stream(text));
    await assert.rejects(put(owner, 'x', 1, path), { code: 'INVALID_ARGUMENT' });
    await assert.rejects(put(owner, 'xxxxx'), { code: 'RATE_LIMITED', retryableOverride: false });
    await assert.rejects(put(owner, 'x', 1, { ...name, parentId: 'missing' }), { code: 'NOT_FOUND' });
    assert.equal(blobs.objects.size, 0);
    await put(owner, 'data');
    await assert.rejects(put(owner, 'no', 1), { code: 'INVALID_ARGUMENT' });
    assert.equal(await get(agent), null);
    assert.deepEqual(await scratch.get(owner, spaceId, name, true), { bytes: 4 });
    assert.equal(blobs.reads, 0);
    assert.equal(await get(owner, { ...parent, nameKey: '._Cafe\u0301' }), 'data');
    await put(agent, 'mine');
    await put(owner, 'new');
    assert.equal(await get(agent), 'mine');
    assert.equal(await get(owner), 'new');
    await scratch.delete(agent, spaceId, name);
    assert.equal(await get(agent), null);
    assert.equal(await get(owner), 'new');
    const other = { ...parent, nameKey: '.DS_Store' };
    await put(agent, '', 0, other);
    assert.equal(await get(agent, other), '');
    assert.deepEqual((await drive.list(owner, spaceId, parent)).items, []);
    assert.deepEqual((await drive.changes(owner, spaceId, collectionId)).events, []);
    await expire();
    assert.equal(await get(owner), null);
    assert.equal(await get(agent, other), null);
  });

  await t.test('normalized null-parent race has one winner and expired tokens cannot renew', async () => {
    const actors = [owner, agent];
    const results = await Promise.allSettled(actors.map((actor, i) =>
      locks.acquire(actor, spaceId, i ? alias : path, 60)));
    const granted = results.filter(r => r.status === 'fulfilled');
    assert.equal(granted.length, 1);
    const index = results.indexOf(granted[0]);
    await denied(Promise.reject(results[1 - index].reason));
    const { lockToken, baseRevision, expiresAt } = granted[0].value;
    assert.equal(baseRevision, null);
    const held = await run(tx => tx.lock(path));
    assert.equal(held.tokenDigest, await driveTokenDigest(lockToken));
    assert.ok(!JSON.stringify(held).includes(lockToken));
    const other = actors[1 - index];
    await denied(run(tx => tx.release(alias, held.tokenDigest), other));
    await denied(run(tx => tx.acquire({ ...held, credentialId: other.credentialId,
      target: { ...parent, nameKey: 'other' } }), other));
    await denied(locks.refresh(other, spaceId, alias, lockToken));
    const renewed = await locks.refresh(actors[index], spaceId, alias, lockToken, 600);
    assert.ok(Date.parse(renewed.expiresAt) > Date.parse(expiresAt));
    assert.equal(renewed.baseRevision, null);
    assert.equal(await locks.check(actors[index], spaceId, path, lockToken), null);
    await expire();
    await denied(locks.check(actors[index], spaceId, path, lockToken));
    await denied(locks.refresh(actors[index], spaceId, path, lockToken));
    await denied(locks.release(actors[index], spaceId, path, lockToken));
  });

  await t.test('only the holder can create, and the lease transfers to the new revision', async () => {
    const { lockToken } = await locks.acquire(owner, spaceId, alias);
    const cmd = { ...parent, op: 'mkdir', name: path.nameKey, idempotencyKey: 'test-create' };
    await denied(drive.mutate(agent, spaceId, cmd));
    await denied(drive.mutate(agent, spaceId, { ...cmd, lockToken }));
    await denied(drive.mutate(owner, spaceId, cmd));
    await denied(locks.release(agent, spaceId, path, lockToken));
    await denied(locks.release(owner, spaceId, path, 'test-wrong'));
    const interrupted = services({ ...store, transaction(scope, work) {
      return store.transaction(scope, tx => work({ ...tx, async bindLock(...args) {
        await tx.bindLock(...args);
        throw new Error('interrupted after transfer');
      } }));
    } }, now, blobs);
    await assert.rejects(interrupted.mutate(owner, spaceId, { ...cmd, lockToken }), /interrupted after transfer/);
    assert.equal(await locks.check(owner, spaceId, path, lockToken), null);
    assert.deepEqual((await drive.list(owner, spaceId, parent)).items, []);
    const made = await drive.mutate(owner, spaceId, { ...cmd, lockToken });
    const ref = { collectionId, nodeId: made.nodeId };
    assert.equal(await run(tx => tx.lock(path)), null);
    assert.equal(await locks.check(owner, spaceId, ref, lockToken), 1);
    await denied(locks.check(agent, spaceId, ref, lockToken));
    await denied(locks.release(agent, spaceId, ref, lockToken));
    await denied(locks.acquire(agent, spaceId, ref));
    await denied(locks.acquire(agent, spaceId, path));
    const child = { ...path, parentId: made.nodeId };
    const nested = await locks.acquire(agent, spaceId, child);
    await locks.release(agent, spaceId, child, nested.lockToken);
    const rename = { ...ref, op: 'rename', expectedRevision: 1, name: 'updated', idempotencyKey: 'test-rename' };
    await denied(drive.mutate(agent, spaceId, { ...rename, lockToken }));
    await denied(drive.mutate(agent, spaceId, rename));
    assert.equal((await drive.mutate(owner, spaceId, { ...rename, lockToken })).revision, 2);
    assert.equal(await locks.check(owner, spaceId, ref, lockToken), 2);
    assert.equal((await locks.refresh(owner, spaceId, ref, lockToken)).baseRevision, 2);
    assert.equal(await locks.check(owner, spaceId, ref, lockToken), 2);
    await locks.release(owner, spaceId, ref, lockToken);
    const fresh = await locks.acquire(agent, spaceId, ref);
    assert.equal(fresh.baseRevision, 2);
    await expire();
    const next = await locks.acquire(owner, spaceId, ref);
    await denied(locks.release(agent, spaceId, ref, fresh.lockToken));
    await locks.release(owner, spaceId, ref, next.lockToken);
  });

  await t.test('a file overwrite uses the granted revision and never falls back to an unconditional write', async () => {
    const target = { parentId: null, name: 'notes' };
    const { lockToken } = await locks.acquire(owner, spaceId, { ...parent, nameKey: target.name });
    const put = (actor, target, text, token, idempotencyKey) => drive.write(actor, spaceId, {
      collectionId, target, bytes: text.length, mimeType: 'text/plain', body: stream(text), lockToken: token, idempotencyKey
    });
    const { nodeId } = await put(owner, target, 'first', lockToken, 'test-notes');
    const ref = { collectionId, nodeId };
    const expectedRevision = await locks.check(owner, spaceId, ref, lockToken);
    assert.equal(expectedRevision, 1);
    const replace = { nodeId, expectedRevision };
    await denied(put(agent, replace, 'first', lockToken, 'test-foreign'));
    await denied(put(agent, replace, 'first', undefined, 'test-blocked'));
    assert.equal((await put(owner, replace, 'second', lockToken, 'test-replace')).revision, 2);
    await assert.rejects(put(owner, replace, 'first', lockToken, 'test-stale'), { code: 'REVISION_CONFLICT' });
    await locks.release(owner, spaceId, ref, lockToken);
    await assert.rejects(put(agent, { nodeId }, 'first', undefined, 'test-unconditional'), { code: 'INVALID_ARGUMENT' });
    assert.equal((await drive.stat(owner, spaceId, ref)).revision, 2);
  });
}

function fixture(access = [read, write]) {
  let clock = Date.UTC(2026, 0, 1);
  const now = () => clock;
  const stamp = new Date(clock).toISOString();
  const root = { collectionId, name: 'Drive', reserved: false, revision: 1, createdAt: stamp, updatedAt: stamp, deletedAt: null };
  const store = createMemoryDriveStore({ spaceId, ownerId: owner.userPrincipalId, now, roots: [root],
    agents: [{ credentialId: agent.credentialId, principalId: 'test-writer', access }] });
  return { store, now, expire(ms = 600_000) { clock += ms; } };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  test('Drive locks and scratch in memory', async t => {
    const { store, now, expire } = fixture();
    await lockCases(t, store, now, expire);
  });

  test('an entry that expires while storage opens its body is never returned', async () => {
    const { store, now, expire } = fixture();
    const blobs = storage();
    const { scratch } = createDriveServices(createDriveDeps({ store, now, blobs, multipart: {},
      bounds: { scratchTtlMs: 100 } }));
    const name = { ...parent, nameKey: '.DS_Store' };
    await scratch.put(owner, spaceId, name, 1, stream('a'));
    let cancelled = false;
    blobs.get = async () => {
      expire(100);
      return { bytes: 1, returnedBytes: 1, body: new ReadableStream({ cancel() { cancelled = true; } }) };
    };
    assert.equal(await scratch.get(owner, spaceId, name), null);
    assert.equal(cancelled, true);
  });

  test('scratch grants are independent and publication checks fresh authority after ingestion', async () => {
    const { store, now } = fixture([write]);
    const blobs = storage();
    const { scratch, driveLocks } = services(store, now, blobs);
    const name = { ...parent, nameKey: '.DS_Store' };
    await assert.rejects(scratch.get(agent, spaceId, name), { code: 'FORBIDDEN' });
    await assert.rejects(driveLocks.acquire(owner, spaceId, name, 0), { code: 'INVALID_ARGUMENT' });
    const lease = await driveLocks.acquire(agent, spaceId, name, 601);
    assert.equal(Date.parse(lease.expiresAt), now() + 600_000);
    await driveLocks.release(agent, spaceId, name, lease.lockToken);
    blobs.put = async () => {
      store.revoke(agent.credentialId);
      return { bytes: 1 };
    };
    await assert.rejects(scratch.put(agent, spaceId, name, 1, stream('a')), { code: 'FORBIDDEN' });
    assert.deepEqual(store.jobs(), []);
  });
}
