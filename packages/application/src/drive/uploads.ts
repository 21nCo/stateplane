import { createHash } from 'node:crypto';
import type {
  DriveNode, StableErrorCode, UploadPart, UploadStatus, UploadTarget, VerifiedCredential
} from '@stateplane/contracts';
import { TransportFailure } from '../errors.js';
import { driveScope, type DriveDeps } from './deps.js';
import { appendDriveHistory, assertDriveRevision, driveDigest, driveText, driveTokenDigest, snapshotDriveScope } from './mutation.js';
import { driveName, drivePath } from './names.js';
import type { DriveTx } from './port.js';
import type { DriveScope, DriveUploads, StoredPart, UploadSession } from './types.js';

function fail(code: StableErrorCode): never { throw new TransportFailure(code); }
const positive = (value: number) => Number.isSafeInteger(value) && value > 0;
const iso = (ms: number) => new Date(ms).toISOString();
function digest(value: string) {
  if (typeof value !== 'string' || !/^[0-9a-f]{64}$/.test(value)) fail('INVALID_ARGUMENT');
  return value;
}

function normalize(target: UploadTarget): UploadTarget {
  if (!target || typeof target !== 'object' || Array.isArray(target)) fail('INVALID_ARGUMENT');
  if (target.nodeId !== undefined) {
    if ('parentId' in target || 'name' in target || !positive(target.expectedRevision)) fail('INVALID_ARGUMENT');
    return { nodeId: driveText(target.nodeId), expectedRevision: target.expectedRevision };
  }
  if ('expectedRevision' in target) fail('INVALID_ARGUMENT');
  return { parentId: target.parentId === null ? null : driveText(target.parentId), name: driveName(target.name) };
}

async function destination(tx: DriveTx, deps: DriveDeps, collectionId: string, target: UploadTarget, token?: string) {
  if (target.nodeId !== undefined) {
    const ref = { collectionId, nodeId: target.nodeId };
    const node = await tx.node(ref);
    if (!node) fail('NOT_FOUND');
    if (node.kind !== 'file') fail('INVALID_ARGUMENT');
    await deps.hooks.assertDriveLocks(tx, [ref], token);
    assertDriveRevision(node, target.expectedRevision);
    if (node.state === 'pending') fail('VERSION_PENDING');
    return node;
  }
  const root = await tx.root(collectionId) ?? fail('NOT_FOUND');
  const name = { collectionId, parentId: target.parentId, nameKey: target.name };
  const parents = await tx.ancestors(name);
  drivePath([...(root.reserved ? [] : [root.name]), ...parents.map(p => p.name), target.name]);
  await deps.hooks.assertDriveLocks(tx, [name], token);
  if (await tx.child(name)) fail('ALREADY_EXISTS');
  if (root.reserved) await tx.assertRootNameFree(name.nameKey);
  return null;
}

function publicPart({ partNumber, sha256, bytes }: UploadPart): UploadPart { return { partNumber, sha256, bytes }; }

async function status(tx: DriveTx, s: UploadSession): Promise<UploadStatus> {
  const { sessionId, collectionId, state, target, sha256, bytes, mimeType, partBytes, partCount, result, expiresAt } = s;
  const parts = (await tx.parts(sessionId)).filter(p => p.state === 'accepted').map(publicPart);
  return { sessionId, collectionId, target, state, expiresAt, bytes, sha256, mimeType, partBytes, partCount, parts, result };
}

async function advance(tx: DriveTx, s: UploadSession, change: Partial<UploadSession>) {
  const next = { ...s, ...change, fence: s.fence + 1, updatedAt: iso(await tx.now()) };
  await tx.saveSession(next, s.fence);
  return next;
}

function current(tx: DriveTx, s: UploadSession) {
  if (s.placementGeneration !== tx.scope.placementGeneration) fail('STALE_PLACEMENT');
}

async function discard(deps: DriveDeps, s: UploadSession) {
  if (s.providerUploadId) await deps.multipart.abort(s.stagingKey, s.providerUploadId).catch(() => {});
  // A lost complete response can leave an object instead of an active multipart upload.
  await deps.blobs.delete(s.stagingKey).catch(() => {});
}

// Hold the last chunk until EOF so a length-bearing provider cannot commit an invalid part.
async function transfer(deps: DriveDeps, s: UploadSession, p: StoredPart, body: ReadableStream<Uint8Array>,
  provider: { mayWrite: boolean }) {
  const hash = createHash('sha256');
  let remaining = p.bytes;
  let last: Uint8Array | undefined;
  let checked = false;
  let refusal: TransportFailure | undefined;
  function reject(code: StableErrorCode): never {
    refusal = new TransportFailure(code);
    throw refusal;
  }
  const stream = body.pipeThrough(new TransformStream<Uint8Array, Uint8Array>({
    transform(chunk, ctl) {
      if (!(chunk instanceof Uint8Array) || chunk.byteLength > remaining) reject('INVALID_ARGUMENT');
      if (!chunk.byteLength) return;
      remaining -= chunk.byteLength;
      const bytes = new Uint8Array(chunk);
      hash.update(bytes);
      if (remaining) ctl.enqueue(bytes);
      else last = bytes;
    },
    flush(ctl) {
      deps.signal?.throwIfAborted();
      if (remaining || !last) reject('INVALID_ARGUMENT');
      if (hash.digest('hex') !== p.sha256) reject('DIGEST_MISMATCH');
      checked = provider.mayWrite = true;
      ctl.enqueue(last);
    }
  }), { signal: deps.signal });
  try {
    if (p.state === 'accepted') {
      await stream.pipeTo(new WritableStream());
      return p.etag!;
    }
    // Aborting the body no longer reaches a store that has all of it, so the wait ends by itself.
    const stopped = new Promise<never>((_, reject) => {
      if (deps.signal?.aborted) reject(deps.signal.reason);
      deps.signal?.addEventListener('abort', () => reject(deps.signal!.reason), { once: true });
    });
    const result = await Promise.race([
      deps.multipart.putPart(s.stagingKey, s.providerUploadId!, p.partNumber, stream, p.bytes), stopped]);
    provider.mayWrite = false;
    if (!checked || result.partNumber !== p.partNumber || !result.etag?.trim()) fail('PROVIDER_UNAVAILABLE');
    return result.etag;
  } catch {
    void stream.cancel().catch(() => {});
    throw refusal ?? new TransportFailure(deps.signal?.aborted ? 'BACKPRESSURE' : 'PROVIDER_UNAVAILABLE');
  }
}

async function ledger(tx: DriveTx, s: UploadSession) {
  const parts = await tx.parts(s.sessionId);
  const missingParts: number[] = [];
  const accepted = new Map(parts.filter(p => p.state === 'accepted' && p.actualSha256 === p.sha256 &&
    p.etag && p.bytes === Math.min(s.partBytes, s.bytes - (p.partNumber - 1) * s.partBytes))
    .map(p => [p.partNumber, p.etag!]));
  for (let i = 1; i <= s.partCount && missingParts.length < 100; i++) if (!accepted.has(i)) missingParts.push(i);
  if (parts.length !== s.partCount || missingParts.length)
    throw Object.assign(new TransportFailure('UPLOAD_INCOMPLETE'), { details: { missingParts } });
  return Array.from({ length: s.partCount }, (_, i) => ({ partNumber: i + 1, etag: accepted.get(i + 1)! }));
}

async function publish(deps: DriveDeps, tx: DriveTx, s: UploadSession, idempotencyKey: string,
  lockToken: string | undefined, fence: number) {
  const { collectionId, sessionId, target, sha256, bytes, mimeType, lockDigest } = s;
  const operation = target.nodeId === undefined ? 'create' : 'write';
  const requestDigest = await driveDigest({ operation, sessionId, request: s.requestDigest, lockDigest });
  return deps.hooks.withDriveMutation(tx, {
    operation, idempotencyKey, requestDigest, sourceCollectionId: collectionId, destinationCollectionId: null
  }, async () => {
    if (s.state !== 'completing' || s.fence !== fence || s.result) fail('CONFLICT');
    current(tx, s);
    const old = await destination(tx, deps, collectionId, target, lockToken);
    const beforeRevision = old?.revision ?? null;
    const version = (old?.headVersion ?? 0) + 1;
    const revision = (beforeRevision ?? 0) + 1;
    const ref = { collectionId, nodeId: old?.nodeId ?? deps.id() };
    const now = iso(await tx.now());
    const node: DriveNode = { ...ref, kind: 'file', name: old?.name ?? target.name!,
      parentId: old ? old.parentId : target.parentId!, revision, headVersion: version,
      verifiedVersion: old?.verifiedVersion ?? null, sha256, bytes, mimeType, state: 'pending',
      createdAt: old?.createdAt ?? now, updatedAt: now, deletedAt: null };
    await tx.saveNode(node, beforeRevision);
    await tx.appendVersion({ ...ref, version, sha256, bytes, mimeType, state: 'pending', sessionId,
      createdBy: tx.scope.principalId, createdAt: now, verifiedAt: null });
    if (!old && lockDigest)
      await tx.bindLock({ collectionId, parentId: node.parentId, nameKey: node.name }, ref, lockDigest);
    const eventId = deps.id();
    await appendDriveHistory(tx, node, eventId);
    await deps.hooks.appendDriveEvent(tx, { ...ref, eventId, operation, revision, oldName: old?.name ?? null,
      oldParentId: old?.parentId ?? null, newName: node.name, newParentId: node.parentId });
    await advance(tx, s, { state: 'pending', result: { ...ref, version } });
    await tx.enqueue({ name: 'drive.verify', sessionId });
    return { ...ref, beforeRevision, revision, version, sha256 };
  });
}

export function createDriveUploads(deps: DriveDeps): DriveUploads {
  const { bounds, store, multipart, blobs } = deps;
  const scope = (a: VerifiedCredential, spaceId: string, collectionId: string, mode: DriveScope['mode'] = 'write') =>
    snapshotDriveScope(driveScope(deps, a, spaceId, [{ collectionId, capability: 'files:write' }], mode));

  async function using<T>(ctx: DriveScope, sessionId: string, work: (tx: DriveTx, s: UploadSession) => Promise<T>,
    lost?: (tx: DriveTx) => Promise<boolean>) {
    driveText(sessionId);
    const result = await store.transaction(ctx, async tx => {
      await tx.require(ctx.access);
      const s = await tx.session(sessionId);
      if (!s || s.collectionId !== ctx.access[0].collectionId) fail('NOT_FOUND');
      if (['opening', 'open', 'completing'].includes(s.state) && (Date.parse(s.expiresAt) <= await tx.now() || await lost?.(tx))) {
        current(tx, s);
        return { expired: await advance(tx, s, { state: 'expired' }) };
      }
      if (s.state === 'expired') {
        current(tx, s);
        return { expired: s };
      }
      return { value: await work(tx, s) };
    });
    if (result.expired) {
      await discard(deps, result.expired);
      throw Object.assign(new TransportFailure('UPLOAD_EXPIRED'), { details: { sessionId } });
    }
    return result.value as T;
  }

  // Coalesce callers within this service. Across isolates only the persisted fence and receipt decide.
  const completing = new Map<string, Promise<void>>();
  async function assemble(s: UploadSession, parts: Awaited<ReturnType<typeof ledger>>) {
    const key = s.stagingKey;
    const pending = completing.get(key);
    if (pending) return pending;
    const attempt = (async () => {
      // A previous worker may have died between the provider commit and the SQL commit.
      let object = await blobs.head(key);
      if (!object) {
        try { await multipart.complete(key, s.providerUploadId!, parts); }
        catch { /* A concurrent completion can consume this provider ID. Check its result below. */ }
        object = await blobs.head(key);
      }
      if (!object) fail('PROVIDER_UNAVAILABLE');
      if (object.bytes !== s.bytes) fail('DIGEST_MISMATCH');
    })();
    completing.set(key, attempt);
    try { await attempt; } finally { completing.delete(key); }
  }

  return {
    async open(a, spaceId, input) {
      const { collectionId, bytes, sha256, mimeType, idempotencyKey, lockToken, partBytes = bounds.partBytes } = input;
      const ctx = scope(a, spaceId, collectionId, 'replay');
      const target = normalize(input.target);
      driveText(idempotencyKey, 256);
      digest(sha256);
      if (!positive(bytes) || !positive(partBytes) || partBytes < bounds.minPartBytes ||
        !/^[!-~]+\/[!-~]+(?:;[ -~]*)?$/.test(driveText(mimeType))) fail('INVALID_ARGUMENT');
      const partCount = Math.ceil(bytes / partBytes);
      if (partBytes > bounds.partBytes || bytes > bounds.uploadBytes || partCount > bounds.maxParts)
        throw new TransportFailure('RATE_LIMITED', false);
      const lockDigest = lockToken === undefined ? null : await driveTokenDigest(lockToken);
      const requestDigest = await driveDigest({ collectionId, target, bytes, sha256, mimeType, partBytes, lockDigest });
      const initial = await store.transaction(ctx, async tx => {
        const replay = await tx.opened(idempotencyKey, collectionId, requestDigest);
        if (replay) return { session: replay, replayed: true };
        await destination(tx, deps, collectionId, target, lockToken);
        const now = await tx.now();
        const sessionId = deps.id();
        const session: UploadSession = { sessionId, collectionId, target, bytes, sha256, mimeType, partBytes,
          partCount, lockDigest, idempotencyKey, requestDigest, principalId: tx.scope.principalId,
          credentialId: tx.scope.credential.credentialId, placementGeneration: tx.scope.placementGeneration,
          policyVersion: tx.scope.policyVersion, state: 'opening', fence: 1, attempts: 0, failureCode: null, cleanedAt: null,
          result: null, providerUploadId: null, updatedAt: iso(now), expiresAt: iso(now + bounds.uploadTtlMs),
          stagingKey: 'drive/' + encodeURIComponent(spaceId) + '/staging/' + encodeURIComponent(sessionId) };
        await tx.saveSession(session, null);
        return { session, replayed: false };
      });
      const { sessionId, stagingKey } = initial.session;
      if (initial.replayed) {
        const ready = await using(ctx, sessionId, async (tx, s) => {
          if (s.state !== 'opening') return status(tx, s);
          if (tx.scope.readOnly) fail('SPACE_UNAVAILABLE');
          current(tx, s);
          await destination(tx, deps, collectionId, s.target, lockToken);
          return null;
        });
        if (ready) return ready;
      }
      const { uploadId } = await multipart.begin(stagingKey, mimeType);
      if (!uploadId) fail('PROVIDER_UNAVAILABLE');
      let unknown = false;
      const record = (scope: DriveScope) => using(scope, sessionId, async (tx, s) => {
        const value = s.state === 'opening' ? await advance(tx, s, { state: 'open', providerUploadId: uploadId }) : s;
        return { view: await status(tx, value), chosen: value.providerUploadId };
      });
      const opened = await record(ctx).catch(error => {
        if (!(error instanceof TransportFailure) || error.code !== 'COMMIT_OUTCOME_UNKNOWN') throw error;
        // Ask once more. A commit that landed has the ID already, and after a rollback this records it for the cleanup.
        unknown = true;
        return record({ ...ctx, signal: undefined, deadline: deps.now() + bounds.timeoutMs });
      }).catch(async error => {
        // As long as the commit may have landed the ID may have an owner, so it is kept. Every refusal leaves it without one.
        if (error instanceof TransportFailure && error.code !== 'COMMIT_OUTCOME_UNKNOWN' &&
          !(unknown && error.code === 'BACKPRESSURE'))
          await multipart.abort(stagingKey, uploadId).catch(() => {});
        throw error;
      });
      if (opened.chosen !== uploadId) await multipart.abort(stagingKey, uploadId).catch(() => {});
      return opened.view;
    },
    async status(a, spaceId, { collectionId, sessionId }) {
      return using(scope(a, spaceId, collectionId, 'replay'), sessionId, status);
    },
    async part(a, spaceId, { collectionId, sessionId, idempotencyKey, part, body }) {
      const ctx = scope(a, spaceId, collectionId);
      driveText(idempotencyKey, 256);
      const input = publicPart(part);
      digest(input.sha256);
      if (!positive(input.partNumber) || !positive(input.bytes) ||
        !(body instanceof ReadableStream) || body.locked) fail('INVALID_ARGUMENT');
      const { session, attempt } = await using(ctx, sessionId, async (tx, s) => {
        current(tx, s);
        if (s.state !== 'open' || !s.providerUploadId) fail('CONFLICT');
        const prior = (await tx.parts(sessionId)).find(p => p.partNumber === input.partNumber);
        if (prior && (prior.sha256 !== input.sha256 || prior.bytes !== input.bytes)) fail('IDEMPOTENCY_MISMATCH');
        if (prior?.state === 'accepted') return { session: s, attempt: prior };
        if (prior?.state === 'writing') fail('RECEIPT_PENDING');
        const attempt: StoredPart = { ...input, sessionId, state: 'writing', actualSha256: null, etag: null,
          attemptFence: (prior?.attemptFence ?? 0) + 1, leaseUntil: iso(ctx.deadline + 2 * bounds.timeoutMs) };
        await tx.savePart(attempt, s.fence, prior?.attemptFence ?? null);
        return { session: s, attempt };
      }, async tx => {
        // Nobody knows whether the call of a lost attempt still writes. Only a new provider upload is safe from it.
        const now = await tx.now();
        return (await tx.parts(sessionId)).some(p => p.partNumber === input.partNumber && p.state === 'writing' &&
          Date.parse(p.leaseUntil) <= now);
      });
      const provider = { mayWrite: false };
      const timeout = AbortSignal.timeout(Math.max(0, ctx.deadline - deps.now()));
      const signal = ctx.signal ? AbortSignal.any([ctx.signal, timeout]) : timeout;
      try {
        const etag = await transfer({ ...deps, signal }, session, attempt, body, provider);
        return await using(ctx, sessionId, async (tx, s) => {
          current(tx, s);
          if (s.fence !== session.fence) fail('CONFLICT');
          if (attempt.state === 'writing') await tx.savePart({ ...attempt, state: 'accepted', etag,
            actualSha256: attempt.sha256 }, session.fence, attempt.attemptFence);
          return input;
        });
      } catch (error) {
        // After an uncertain answer the slot stays in writing, and the end of its lease ends the session.
        if (attempt.state === 'writing' && !provider.mayWrite) {
          // A disconnect can also land between the provider response and acceptance.
          // A fresh read avoids overwriting an already committed or superseded attempt.
          const cleanup = { ...ctx, signal: undefined, deadline: deps.now() + bounds.timeoutMs };
          await using(cleanup, sessionId, async (tx, s) => {
            if (s.fence !== session.fence) return;
            const saved = (await tx.parts(sessionId)).find(p => p.partNumber === attempt.partNumber);
            if (saved?.state === 'writing' && saved.attemptFence === attempt.attemptFence)
              await tx.savePart({ ...attempt, state: 'failed' }, session.fence, attempt.attemptFence);
          });
        }
        throw error;
      }
    },
    async complete(a, spaceId, { collectionId, sessionId, idempotencyKey, lockToken }) {
      const ctx = scope(a, spaceId, collectionId, 'replay');
      driveText(idempotencyKey, 256);
      const lockDigest = lockToken === undefined ? null : await driveTokenDigest(lockToken);
      const { session, parts } = await using(ctx, sessionId, async (tx, s) => {
        if (s.lockDigest !== lockDigest) fail('LOCKED');
        if (s.result) return { session: s, parts: null };
        current(tx, s);
        if (tx.scope.readOnly) fail('SPACE_UNAVAILABLE');
        if ((s.state !== 'open' && s.state !== 'completing') || !s.providerUploadId) fail('CONFLICT');
        await destination(tx, deps, collectionId, s.target, lockToken);
        const parts = await ledger(tx, s);
        const session = s.state === 'open' ? await advance(tx, s, { state: 'completing' }) : s;
        return { session, parts };
      });
      if (parts) {
        try { await assemble(session, parts); }
        catch (error) {
          // A competing isolate can publish and verify (removing staging) before our HEAD.
          const published = await using(ctx, sessionId, async (_tx, s) => !!s.result);
          if (!published) throw error;
        }
      }
      return using(ctx, sessionId, (tx, s) => publish(deps, tx, s, idempotencyKey, lockToken, session.fence));
    },
    async abort(a, spaceId, { collectionId, sessionId, idempotencyKey }) {
      driveText(idempotencyKey, 256);
      const aborted = await using(scope(a, spaceId, collectionId), sessionId, async (tx, s) => {
        current(tx, s);
        if (s.state === 'aborted') return s;
        if (s.result || s.state === 'failed') fail('CONFLICT');
        return advance(tx, s, { state: 'aborted' });
      });
      await discard(deps, aborted);
    }
  };
}
