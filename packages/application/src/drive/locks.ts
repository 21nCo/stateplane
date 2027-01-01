import type { VerifiedCredential } from '@stateplane/contracts';
import { BlobWriteError } from '../blobs.js';
import { TransportFailure } from '../errors.js';
import { driveScope, type DriveDeps } from './deps.js';
import { driveDigest, driveText, driveTokenDigest, snapshotDriveScope } from './mutation.js';
import { driveName, drivePath } from './names.js';
import type { DriveTx } from './port.js';
import type { DriveServices } from './service.js';
import type { DriveLocks, DriveScratch, LockTarget, NamedChild } from './types.js';

function invalid(): never { throw new TransportFailure('INVALID_ARGUMENT'); }
function locked(): never { throw new TransportFailure('LOCKED'); }

function targetOf(input: LockTarget): LockTarget {
  if (!input || typeof input !== 'object' || Array.isArray(input)) invalid();
  const collectionId = driveText(input.collectionId);
  if ('nodeId' in input) {
    if ('nameKey' in input || 'parentId' in input) invalid();
    return { collectionId, nodeId: driveText(input.nodeId) };
  }
  const { parentId, nameKey } = input;
  return { collectionId, parentId: parentId === null ? null : driveText(parentId), nameKey: driveName(nameKey) };
}

function scratchName(input: NamedChild): NamedChild {
  const name = targetOf(input);
  if ('nodeId' in name || !(name.nameKey === '.DS_Store' || name.nameKey.startsWith('._'))) invalid();
  return name;
}

async function checkPath(tx: DriveTx, name: NamedChild) {
  const root = await tx.root(name.collectionId);
  if (!root) throw new TransportFailure('NOT_FOUND');
  const parents = await tx.ancestors(name);
  drivePath([...(root.reserved ? [] : [root.name]), ...parents.map(p => p.name), name.nameKey]);
  return root;
}

async function owned(tx: DriveTx, target: LockTarget, token: string) {
  const digest = await driveTokenDigest(token);
  const lock = await tx.lock(target);
  if (!lock || lock.credentialId !== tx.scope.credential.credentialId ||
    lock.tokenDigest !== digest || !(Date.parse(lock.expiresAt) > await tx.now())) locked();
  return lock;
}

async function visibleLock(tx: DriveTx, target: LockTarget, token: string) {
  const lock = await owned(tx, target, token);
  if ('nodeId' in target) {
    if (!await tx.node(target)) locked();
  } else await checkPath(tx, target);
  return lock;
}

function admission(tx: DriveTx) {
  const { placementGeneration, principalId, credential } = tx.scope;
  return { placementGeneration, principalId, credentialId: credential.credentialId };
}

function revalidate(tx: DriveTx, prior: ReturnType<typeof admission>) {
  if (tx.scope.placementGeneration !== prior.placementGeneration) throw new TransportFailure('STALE_PLACEMENT');
  if (tx.scope.principalId !== prior.principalId || tx.scope.credential.credentialId !== prior.credentialId)
    throw new TransportFailure('FORBIDDEN');
}

export function createDriveLocks(deps: DriveDeps): Pick<DriveServices, 'driveLocks' | 'scratch'> {
  const { store, blobs, bounds } = deps;
  const scope = (a: VerifiedCredential, s: string, { collectionId }: LockTarget, read = false) =>
    driveScope(deps, a, s, [{ collectionId, capability: read ? 'files:read' : 'files:write' }], read ? 'read' : 'write');

  async function expiry(tx: DriveTx, seconds = bounds.lockSeconds) {
    if (!Number.isSafeInteger(seconds) || seconds <= 0) invalid();
    return new Date(await tx.now() + Math.min(seconds, bounds.lockSeconds) * 1000).toISOString();
  }

  const driveLocks: DriveLocks = {
    async acquire(a, s, input, seconds) {
      const target = targetOf(input);
      return store.transaction(scope(a, s, target), async tx => {
        let baseRevision = null;
        if ('nodeId' in target) {
          const node = await tx.node(target);
          if (!node) throw new TransportFailure('NOT_FOUND');
          baseRevision = node.revision;
        } else {
          const root = await checkPath(tx, target);
          if (await tx.child(target)) locked();
          if (root.reserved) await tx.assertRootNameFree(target.nameKey);
        }
        const expiresAt = await expiry(tx, seconds);
        const lockToken = deps.token();
        await tx.acquire({ target, baseRevision, expiresAt, credentialId: tx.scope.credential.credentialId,
          tokenDigest: await driveTokenDigest(lockToken) });
        return { lockToken, expiresAt, baseRevision };
      });
    },
    async check(a, s, input, token) {
      const target = targetOf(input);
      return store.transaction({ ...scope(a, s, target), mode: 'read' },
        async tx => (await visibleLock(tx, target, token)).baseRevision);
    },
    async refresh(a, s, input, token, seconds) {
      const target = targetOf(input);
      return store.transaction(scope(a, s, target), async tx => {
        const lock = await visibleLock(tx, target, token);
        const expiresAt = await expiry(tx, seconds);
        // The fence spans both calls. Reacquisition must still match the original CAS.
        await tx.release(target, lock.tokenDigest);
        await tx.acquire({ ...lock, expiresAt });
        return { expiresAt, baseRevision: lock.baseRevision };
      });
    },
    async release(a, s, input, token) {
      const target = targetOf(input);
      await store.transaction(scope(a, s, target), async tx => {
        const lock = await owned(tx, target, token);
        await tx.release(target, lock.tokenDigest);
      });
    }
  };

  const scratch: DriveScratch = {
    async get(a, s, input, head = false) {
      const name = scratchName(input);
      const request = snapshotDriveScope(scope(a, s, name, true));
      const { entry, admitted } = await store.transaction(request, async tx =>
        ({ entry: await tx.scratch(name), admitted: admission(tx) }));
      if (!entry) return null;
      const { bytes, objectKey } = entry;
      if (head) return { bytes };
      const object = await blobs.get(objectKey);
      if (!object) throw new TransportFailure('PROVIDER_UNAVAILABLE');
      let released = false;
      try {
        if (object.bytes !== bytes || object.returnedBytes !== bytes) throw new TransportFailure('DIGEST_MISMATCH');
        // Recheck the grant and the exact entry after provider I/O.
        const current = await store.transaction(request, async tx => {
          revalidate(tx, admitted);
          return tx.scratch(name);
        });
        if (current?.objectKey !== objectKey) return null;
        released = true;
        return { bytes, body: object.body };
      } finally {
        if (!released) void object.body.cancel().catch(() => {});
      }
    },
    async put(a, s, input, bytes, body) {
      const name = scratchName(input);
      if (!Number.isSafeInteger(bytes) || bytes < 0 || !(body instanceof ReadableStream) || body.locked) invalid();
      if (bytes > bounds.scratchBytes) throw new TransportFailure('RATE_LIMITED', false);
      const request = snapshotDriveScope(scope(a, s, name));
      const admitted = await store.transaction(request, async tx => {
        await checkPath(tx, name);
        return admission(tx);
      });
      const objectKey = `drive/${encodeURIComponent(s)}/scratch/` + await driveDigest([admitted.credentialId, name, deps.id()]);
      const timeout = AbortSignal.timeout(Math.max(0, request.deadline - deps.now()));
      const signal = deps.signal ? AbortSignal.any([deps.signal, timeout]) : timeout;
      const options = { bytes, signal, ifAbsent: true };
      try {
        const result = await blobs.put(objectKey, body, options);
        if (result.bytes !== bytes) throw new TransportFailure('DIGEST_MISMATCH');
      } catch (error) {
        if (signal.aborted) throw new TransportFailure('BACKPRESSURE');
        if (error instanceof BlobWriteError && error.reason === 'length') invalid();
        throw error;
      }
      await store.transaction(request, async tx => {
        revalidate(tx, admitted);
        await checkPath(tx, name);
        const expiresAt = new Date(await tx.now() + bounds.scratchTtlMs).toISOString();
        await tx.saveScratch(name, { ...name, credentialId: admitted.credentialId, bytes, objectKey, expiresAt });
      });
    },
    async delete(a, s, input) {
      const name = scratchName(input);
      await store.transaction(scope(a, s, name), tx => tx.saveScratch(name, null));
    }
  };
  return { driveLocks, scratch };
}
