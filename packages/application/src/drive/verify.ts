import { createHash } from 'node:crypto';
import type { DriveNode } from '@stateplane/contracts';
import { BlobWriteError } from '../blobs.js';
import { TransportFailure } from '../errors.js';
import { driveScope, type DriveDeps } from './deps.js';
import { createManifestWriter } from './manifest.js';
import { appendDriveHistory, driveDigest, driveText, snapshotDriveScope } from './mutation.js';
import type { DriveTx } from './port.js';
import type { ChunkManifest, UploadSession } from './types.js';

type Binding = NonNullable<DriveDeps['verification']>;
type Promotion = { objectKey: string; manifest: ChunkManifest };
type Outcome = Promotion | 'DIGEST_MISMATCH' | 'VERIFICATION_TIMED_OUT';

async function pending(tx: DriveTx, binding: Omit<Binding, 'credential'>, sessionId: string, fence: number) {
  if (tx.scope.placementGeneration !== binding.placementGeneration) return null;
  const s = await tx.session(sessionId);
  if (!s || s.state !== 'pending' || s.fence !== fence || !s.result ||
    s.placementGeneration !== binding.placementGeneration || s.collectionId !== binding.collectionId ||
    s.result.collectionId !== binding.collectionId || tx.scope.spaceId !== binding.spaceId) return null;
  const { nodeId, version } = s.result;
  if (s.target.nodeId !== undefined && s.target.nodeId !== nodeId) return null;
  const node = await tx.node(s.result);
  if (!node || node.kind !== 'file' || node.headVersion !== version || node.state !== 'pending' ||
    node.bytes !== s.bytes || node.sha256 !== s.sha256 || node.mimeType !== s.mimeType) return null;
  const head = await tx.version(s.result, version);
  if (!head || head.sessionId !== sessionId || head.state !== 'pending' || head.bytes !== s.bytes ||
    head.sha256 !== s.sha256 || head.mimeType !== s.mimeType) return null;
  return { s, node };
}

type DigestStream = WritableStream<Uint8Array> & { digest: Promise<ArrayBuffer> };
function wholeDigest() {
  const Stream = (crypto as unknown as { DigestStream?: new (algorithm: string) => DigestStream }).DigestStream;
  if (Stream) {
    const stream = new Stream('SHA-256');
    const writer = stream.getWriter();
    void stream.digest.catch(() => {});
    return {
      update: (chunk: Uint8Array) => writer.write(chunk),
      async finish() {
        await writer.close();
        return Buffer.from(await stream.digest).toString('hex');
      },
      cancel() { void writer.abort().catch(() => {}); }
    };
  }
  const hash = createHash('sha256');
  return {
    async update(chunk: Uint8Array) { hash.update(chunk); },
    async finish() { return hash.digest('hex'); },
    cancel() { hash.destroy(); }
  };
}

function mismatch(): never { throw new TransportFailure('DIGEST_MISMATCH'); }

async function staging(deps: DriveDeps, s: UploadSession) {
  const object = await deps.blobs.get(s.stagingKey);
  if (!object) throw new TransportFailure('PROVIDER_UNAVAILABLE');
  if (deps.signal?.aborted || object.bytes !== s.bytes || object.returnedBytes !== s.bytes) {
    void object.body.cancel().catch(() => {});
    deps.signal?.throwIfAborted();
    mismatch();
  }
  return object.body;
}

// Restart the whole hash and the chunk writer together. A byte offset alone cannot resume SHA-256.
async function scan(deps: DriveDeps, s: UploadSession, spaceId: string, signal: AbortSignal) {
  const source = await staging(deps, s);
  const chunks = createManifestWriter(deps, spaceId);
  const whole = wholeDigest();
  const reader = source.getReader();
  const cancel = () => { void reader.cancel().catch(() => {}); };
  signal.addEventListener('abort', cancel, { once: true });
  let bytes = 0;
  try {
    for (;;) {
      signal.throwIfAborted();
      const part = await reader.read();
      signal.throwIfAborted();
      if (part.done) break;
      bytes += part.value.byteLength;
      if (bytes > s.bytes) mismatch();
      await chunks.update(part.value);
      await whole.update(part.value);
    }
    if (bytes !== s.bytes || await whole.finish() !== s.sha256) mismatch();
    return chunks;
  } catch (error) {
    cancel();
    whole.cancel();
    throw error;
  } finally {
    signal.removeEventListener('abort', cancel);
    reader.releaseLock();
  }
}

// Head and get have no signal parameter. Late reads must not keep the job from settling.
async function bounded<T>(signal: AbortSignal, work: () => Promise<T>): Promise<T> {
  signal.throwIfAborted();
  let cancel!: () => void;
  const aborted = new Promise<never>((_, reject) => {
    cancel = () => reject(signal.reason);
    signal.addEventListener('abort', cancel, { once: true });
  });
  try { return await Promise.race([aborted, work()]); }
  finally { signal.removeEventListener('abort', cancel); }
}

async function promote(deps: DriveDeps, spaceId: string, s: UploadSession,
  chunks: ReturnType<typeof createManifestWriter>): Promise<Promotion> {
  const { sha256, bytes } = s;
  const objectKey = 'drive/' + encodeURIComponent(spaceId) + '/blobs/' + sha256;
  const existing = await deps.blobs.head(objectKey);
  deps.signal?.throwIfAborted();
  if (existing) {
    if (existing.bytes !== bytes || existing.sha256 !== sha256) mismatch();
  } else {
    // The store verifies the second read atomically, including a replacement after the scan.
    const source = await staging(deps, s);
    const options = { bytes, sha256, ifAbsent: true, contentType: 'application/octet-stream', signal: deps.signal };
    try {
      const stored = await deps.blobs.put(objectKey, source, options);
      if (stored.bytes !== bytes || stored.sha256 !== sha256) mismatch();
    } catch (error) {
      void source.cancel().catch(() => {});
      if (error instanceof BlobWriteError && (error.reason === 'digest' || error.reason === 'length')) mismatch();
      if ((error as { code?: unknown })?.code !== 'STORAGE_PRECONDITION_FAILED') throw error;
      const other = await deps.blobs.head(objectKey);
      if (other?.bytes !== bytes || other.sha256 !== sha256) mismatch();
    }
  }
  deps.signal?.throwIfAborted();
  return { objectKey, manifest: await chunks.finish(sha256) };
}

async function finish(deps: DriveDeps, tx: DriveTx, s: UploadSession, node: DriveNode, outcome: Outcome) {
  const { sessionId, fence, collectionId, sha256, bytes } = s;
  const { nodeId, version } = s.result!;
  const ref = { collectionId, nodeId };
  const operation = typeof outcome === 'string' ? 'fail' : 'verify';
  const requestDigest = await driveDigest({ operation, sessionId, fence, ...ref, version, sha256, bytes });
  await deps.hooks.withDriveMutation(tx, { operation, requestDigest, idempotencyKey: requestDigest,
    sourceCollectionId: collectionId, destinationCollectionId: null }, async () => {
    // Completion checked the locks. One taken since then must not keep the version pending.
    const updatedAt = new Date(await tx.now()).toISOString();
    const state = typeof outcome === 'string' ? 'failed' : 'verified';
    if (typeof outcome !== 'string') {
      await tx.saveBlob({ spaceId: tx.scope.spaceId, sha256, bytes, objectKey: outcome.objectKey,
        storeChecksum: sha256, manifestSha256: outcome.manifest.manifestSha256, verifiedAt: updatedAt });
      await tx.saveManifest(outcome.manifest);
    }
    const revision = node.revision + 1;
    const image: DriveNode = { ...node, state, revision, updatedAt,
      verifiedVersion: state === 'verified' ? version : node.verifiedVersion };
    await tx.saveNode(image, node.revision);
    await tx.finishVersion(ref, version, sessionId, fence, state);
    await tx.saveSession({ ...s, state, fence: fence + 1, attempts: s.attempts + 1, updatedAt,
      failureCode: typeof outcome === 'string' ? outcome : null }, fence);
    const eventId = deps.id();
    await appendDriveHistory(tx, image, eventId);
    await deps.hooks.appendDriveEvent(tx, { ...ref, eventId, operation, revision, oldName: node.name,
      newName: node.name, oldParentId: node.parentId, newParentId: node.parentId });
    return { ...ref, beforeRevision: node.revision, revision, version, sha256 };
  });
}

export async function verifyUpload(deps: DriveDeps, sessionId: string, fence: number, signal: AbortSignal): Promise<void> {
  if (!deps.verification) throw new TransportFailure('FORBIDDEN');
  const binding = { ...deps.verification };
  driveText(sessionId);
  if (!Number.isSafeInteger(fence) || fence <= 0) throw new TransportFailure('INVALID_ARGUMENT');
  const { spaceId, credential, collectionId } = binding;
  const lease = deps.signal ? AbortSignal.any([signal, deps.signal]) : signal;
  const context = snapshotDriveScope(driveScope({ ...deps, signal: lease }, credential, spaceId,
    [{ collectionId, capability: 'files:write' }], 'write'));
  const inspect = (tx: DriveTx) => pending(tx, binding, sessionId, fence);
  const read = { ...context, mode: 'read' as const };
  const start = await deps.store.transaction(read, inspect);
  if (!start) return;

  // Reserve time to settle the delivery. A deadline says nothing about content integrity.
  const remaining = context.deadline - deps.now();
  const budget = AbortSignal.timeout(Math.max(0, remaining - Math.min(1000, Math.floor(remaining / 4))));
  const pass = AbortSignal.any([lease, budget]);
  const provider = { ...deps, signal: pass };
  let outcome: Outcome;
  try {
    const chunks = await bounded(pass, () => scan(provider, start.s, spaceId, pass));
    if (!await deps.store.transaction(read, inspect)) return;
    outcome = await bounded(pass, () => promote(provider, spaceId, start.s, chunks));
  } catch (error) {
    lease.throwIfAborted();
    if (budget.aborted) throw new TransportFailure('BACKPRESSURE', true);
    if (error instanceof TransportFailure && error.code === 'DIGEST_MISMATCH') outcome = 'DIGEST_MISMATCH';
    else {
      // A competing delivery may already have committed and removed the staging key.
      if (!await deps.store.transaction(read, inspect)) return;
      throw error;
    }
  }
  const committed = await deps.store.transaction(context, async tx => {
    const live = await inspect(tx);
    if (!live) return false;
    await finish(deps, tx, live.s, live.node, outcome);
    return true;
  });
  if (committed) await deps.blobs.delete(start.s.stagingKey);
}

export async function failStalledUploads(deps: DriveDeps, signal: AbortSignal): Promise<{ failed: number; left: string[] }> {
  const deadline = Math.min(deps.deadline ?? Infinity, deps.now() + deps.bounds.timeoutMs);
  const limit = 100;
  const left: string[] = [];
  let failed = 0, after = '';
  for (;;) {
    const page = await deps.store.stalledUploads(deps.bounds.pendingTtlMs, after, limit, deadline);
    for (const upload of page) {
      signal.throwIfAborted();
      const { sessionId } = upload;
      try {
        if (await upload.transaction(async tx => {
          const s = await tx.session(sessionId);
          if (s?.state !== 'pending') return false;
          const { spaceId, placementGeneration } = tx.scope;
          const live = await pending(tx, { spaceId, placementGeneration, collectionId: s.collectionId }, sessionId, s.fence);
          if (!live) throw new TransportFailure('CONFLICT');
          await finish(deps, tx, live.s, live.node, 'VERIFICATION_TIMED_OUT');
          return true;
        })) failed++;
      } catch { left.push(sessionId); }
      after = sessionId;
    }
    if (page.length < limit) return { failed, left };
  }
}
