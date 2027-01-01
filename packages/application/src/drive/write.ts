import { createHash } from 'node:crypto';
import type { DriveNode, UploadTarget } from '@stateplane/contracts';
import { BlobWriteError } from '../blobs.js';
import { TransportFailure } from '../errors.js';
import { driveScope, type DriveDeps, type MutationHandler } from './deps.js';
import { createManifestWriter } from './manifest.js';
import { appendDriveHistory, assertDriveRevision, driveDigest, driveText, driveTokenDigest } from './mutation.js';
import { driveName } from './names.js';
import type { DriveTx } from './port.js';
import type { DriveServices, WholeFileCommand } from './service.js';
import type { ChunkManifest, DriveResult, LockTarget, VerifiedBlobRef } from './types.js';

type FileMutation = MutationHandler<'create' | 'write' | 'rename' | 'delete' | 'restore'>;
type FileCommand = Parameters<FileMutation>[2];
type Content = { objectKey: string; manifest: ChunkManifest };
interface Proof {
  spaceId: string; credentialId: string; principalId: string; placementGeneration: number;
  requestDigest: string; idempotencyKey: string; content: Content | null; deadline: number;
}

function invalid(): never { throw new TransportFailure('INVALID_ARGUMENT'); }
function mismatch(): never { throw new TransportFailure('DIGEST_MISMATCH'); }
function denied(): never { throw new TransportFailure('FORBIDDEN'); }

function targetOf(target: UploadTarget) {
  if (!target || typeof target !== 'object' || Array.isArray(target)) invalid();
  const { nodeId, expectedRevision, parentId, name } = target;
  if (nodeId !== undefined) {
    if (parentId !== undefined || name !== undefined || typeof expectedRevision !== 'number' ||
      !Number.isSafeInteger(expectedRevision) || expectedRevision < 1)
      invalid();
    return { op: 'write' as const, nodeId: driveText(nodeId), expectedRevision };
  }
  if (expectedRevision !== undefined) invalid();
  return { op: 'create' as const, parentId: parentId === null ? null : driveText(parentId), name: driveName(name) };
}

async function fingerprint(cmd: FileCommand) {
  const { idempotencyKey, lockToken, ...request } = cmd;
  void idempotencyKey;
  return driveDigest(lockToken === undefined ? request : { ...request, lockDigest: await driveTokenDigest(lockToken) });
}

// Own the bounded buffer. A caller may reuse a stream chunk as soon as the
// next read starts. Hash exactly the bytes that will go to object storage.
async function ingest(deps: DriveDeps, spaceId: string, body: WholeFileCommand['body'], bytes: number,
  expected: string | undefined, signal: AbortSignal) {
  const data = new Uint8Array(bytes);
  const hash = createHash('sha256');
  const writer = createManifestWriter({ ...deps, signal }, spaceId);
  let offset = 0;
  function live() {
    if (signal.aborted) throw new TransportFailure('BACKPRESSURE');
  }
  async function accept(chunk: Uint8Array) {
    live();
    if (!(chunk instanceof Uint8Array) || chunk.byteLength > bytes - offset) invalid();
    data.set(chunk, offset);
    const part = data.subarray(offset, offset + chunk.byteLength);
    offset += part.byteLength;
    hash.update(part);
    await writer.update(part);
  }
  if (body instanceof Uint8Array) await accept(body);
  else {
    if (!(body instanceof ReadableStream) || body.locked) invalid();
    const reader = body.getReader();
    const cancel = () => { void reader.cancel().catch(() => {}); };
    signal.addEventListener('abort', cancel, { once: true });
    try {
      for (;;) {
        live();
        const part = await reader.read();
        if (part.done) break;
        await accept(part.value);
      }
    } catch (error) {
      cancel();
      live();
      throw error;
    } finally {
      signal.removeEventListener('abort', cancel);
      reader.releaseLock();
    }
  }
  live();
  if (offset !== bytes) invalid();
  const sha256 = hash.digest('hex');
  if (expected !== undefined && sha256 !== expected) mismatch();

  async function persist(): Promise<Content> {
    live();
    const objectKey = `drive/${encodeURIComponent(spaceId)}/blobs/${sha256}`;
    const options = { sha256, bytes, contentType: 'application/octet-stream', ifAbsent: true, signal };
    try {
      const stored = await deps.blobs.put(objectKey, data, options);
      if (stored.sha256 !== sha256 || stored.bytes !== bytes) mismatch();
    } catch (error) {
      live();
      if (error instanceof BlobWriteError && error.reason === 'digest') mismatch();
      if ((error as { code?: unknown })?.code !== 'STORAGE_PRECONDITION_FAILED') throw error;
      const existing = await deps.blobs.head(objectKey);
      if (existing?.bytes !== bytes || existing.sha256 !== sha256) mismatch();
    }
    live();
    return { objectKey, manifest: await writer.finish(sha256) };
  }
  return { sha256, persist };
}

async function apply(deps: DriveDeps, tx: DriveTx, cmd: FileCommand, proof?: Proof): Promise<DriveResult> {
  const { collectionId, op, lockToken } = cmd;
  const ref = { collectionId, nodeId: op === 'create' ? driveText(deps.id()) : cmd.nodeId };
  const prior = op === 'create' ? null : await tx.node(ref, op === 'restore');
  if (op !== 'create' && !prior) throw new TransportFailure('NOT_FOUND');
  const parentId = op === 'create' ? cmd.parentId : prior!.parentId;
  const name = op === 'create' || op === 'rename' ? cmd.name : prior!.name;
  const path = { collectionId, parentId, nameKey: name };
  const targets: LockTarget[] = prior ? [ref] : [];
  const bindsName = op === 'create' || op === 'restore' || op === 'rename';
  if (bindsName) targets.push(path);
  await deps.hooks.assertDriveLocks(tx, targets, lockToken);
  const beforeRevision = op === 'create' ? null : cmd.expectedRevision;
  assertDriveRevision(prior, beforeRevision);
  if (op === 'write' && prior?.kind !== 'file') invalid();
  if (bindsName) {
    const sibling = await tx.child(path);
    if (sibling && (op === 'create' || sibling.nodeId !== ref.nodeId)) throw new TransportFailure('ALREADY_EXISTS');
  }
  const bind = bindsName && lockToken !== undefined && await tx.lock(path);
  const now = new Date(await tx.now()).toISOString();
  const revision = (beforeRevision ?? 0) + 1;
  const base = { ...ref, name, parentId, revision, createdAt: prior?.createdAt ?? now, updatedAt: now,
    deletedAt: op === 'delete' ? now : null };
  let node: DriveNode;
  if (op === 'create' || op === 'write') {
    if (!proof?.content) throw new TransportFailure('SPACE_UNAVAILABLE');
    const { objectKey, manifest } = proof.content;
    const { bytes, sha256, mimeType } = cmd.blob;
    const version = (prior?.headVersion ?? 0) + 1;
    await tx.saveBlob({ spaceId: tx.scope.spaceId, objectKey, sha256, bytes, storeChecksum: sha256,
      manifestSha256: manifest.manifestSha256, verifiedAt: now });
    await tx.saveManifest(manifest);
    node = { ...base, kind: 'file', state: 'verified', headVersion: version, verifiedVersion: version,
      bytes, sha256, mimeType };
    await tx.saveNode(node, beforeRevision);
    await tx.appendVersion({ ...ref, version, state: 'verified', bytes, sha256, mimeType, sessionId: null,
      createdBy: tx.scope.principalId, createdAt: now, verifiedAt: now });
  } else {
    node = { ...prior!, ...base };
    await tx.saveNode(node, beforeRevision);
  }
  if (bind) await tx.bindLock(path, ref, bind.tokenDigest);
  const eventId = deps.id();
  await appendDriveHistory(tx, node, eventId);
  await deps.hooks.appendDriveEvent(tx, { ...ref, operation: op, eventId, revision,
    oldName: prior?.name ?? null, oldParentId: prior?.parentId ?? null,
    newName: node.deletedAt ? null : name, newParentId: node.deletedAt ? null : parentId });
  return { ...ref, beforeRevision, revision, version: node.headVersion, sha256: node.sha256 };
}

export function createDriveWrite(deps: DriveDeps, mutate: DriveServices['mutate']): Pick<DriveServices, 'write'> &
  { mutateFile: MutationHandler<'create' | 'write' | 'rename' | 'delete' | 'restore'> } {
  const proofs = new WeakMap<VerifiedBlobRef, Proof>();
  const access = (collectionId: string) => [{ collectionId, capability: 'files:write' }] as const;
  return {
    async write(actor, spaceId, input) {
      const credential = Object.freeze({ ...actor });
      const collectionId = driveText(input?.collectionId);
      const target = targetOf(input.target);
      const idempotencyKey = driveText(input.idempotencyKey, 256);
      const { bytes, sha256, body, lockToken } = input;
      const mimeType = driveText(input.mimeType);
      if (!/^[!-~]+\/[!-~]+(?:;[ -~]*)?$/.test(mimeType) || !Number.isSafeInteger(bytes) || bytes < 0 ||
        (sha256 !== undefined && (typeof sha256 !== 'string' || !/^[0-9a-f]{64}$/.test(sha256)))) invalid();
      if (bytes > deps.bounds.wholeFileBytes) throw new TransportFailure('RATE_LIMITED', false);
      const lock = lockToken === undefined ? {} : { lockToken: driveText(lockToken, 1024) };
      const scope = driveScope(deps, credential, spaceId, access(collectionId), 'read');
      const admission = await deps.store.transaction(scope, async tx => ({
        principalId: tx.scope.principalId, placementGeneration: tx.scope.placementGeneration
      }));
      const timeout = AbortSignal.timeout(Math.max(0, scope.deadline - deps.now()));
      const signal = deps.signal ? AbortSignal.any([timeout, deps.signal]) : timeout;
      const verified = await ingest(deps, spaceId, body, bytes, sha256, signal);
      const blob = Object.freeze({ sha256: verified.sha256, bytes, mimeType }) as VerifiedBlobRef;
      const cmd = { ...target, ...lock, collectionId, idempotencyKey, blob };
      // Deduplicate only after the caller has supplied the actual bytes. A
      // replay needs no provider calls, including in a read-only space.
      const known = await deps.store.transaction(scope, async tx => {
        if (tx.scope.placementGeneration !== admission.placementGeneration) throw new TransportFailure('STALE_PLACEMENT');
        if (tx.scope.principalId !== admission.principalId) denied();
        if (tx.scope.readOnly) return null;
        const existing = await tx.blob(blob.sha256);
        if (!existing) return undefined;
        const manifest = await tx.manifest(blob.sha256);
        if (!manifest || existing.bytes !== bytes || existing.manifestSha256 !== manifest.manifestSha256) mismatch();
        return { objectKey: existing.objectKey, manifest };
      });
      const content = known === undefined ? await verified.persist() : known;
      proofs.set(blob, { ...admission, spaceId, credentialId: credential.credentialId, idempotencyKey, content,
        requestDigest: await fingerprint(cmd), deadline: scope.deadline });
      try { return await mutate(credential, spaceId, cmd); }
      finally { proofs.delete(blob); }
    },
    async mutateFile(actor, spaceId, input) {
      const cmd = { ...input };
      const { collectionId, idempotencyKey, op } = cmd;
      const scope = driveScope(deps, { ...actor }, spaceId, access(collectionId), 'replay');
      let proof: Proof | undefined;
      if (op === 'create' || op === 'write') {
        proof = proofs.get(cmd.blob);
        if (!proof || proof.spaceId !== spaceId || proof.credentialId !== scope.credential.credentialId ||
          proof.idempotencyKey !== idempotencyKey) denied();
        proofs.delete(cmd.blob);
      }
      const requestDigest = await fingerprint(cmd);
      if (proof && proof.requestDigest !== requestDigest) denied();
      const intent = { operation: op, idempotencyKey, sourceCollectionId: collectionId,
        destinationCollectionId: null, requestDigest };
      return deps.store.transaction({ ...scope, deadline: proof?.deadline ?? scope.deadline }, async tx => {
        if (proof && proof.placementGeneration !== tx.scope.placementGeneration) throw new TransportFailure('STALE_PLACEMENT');
        if (proof && proof.principalId !== tx.scope.principalId) denied();
        return deps.hooks.withDriveMutation(tx, intent, () => apply(deps, tx, cmd, proof));
      });
    }
  };
}
