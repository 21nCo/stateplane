import { createHash } from 'node:crypto';
import { driveBounds } from '@stateplane/contracts';
import { TransportFailure } from '../errors.js';
import type { ByteRange } from '../host.js';
import type { DriveDeps } from './deps.js';
import type { ChunkManifest, DriveBlob } from './types.js';

const { chunkBytes } = driveBounds;
const digestBytes = 32;
const digestPattern = /^[0-9a-f]{64}$/;

function corrupt(): never { throw new TransportFailure('DIGEST_MISMATCH'); }

async function openBody(deps: Pick<DriveDeps, 'blobs' | 'signal'>, key: string, bytes: number, sha256: string, range?: ByteRange) {
  if (deps.signal?.aborted) throw new TransportFailure('BACKPRESSURE');
  const object = await deps.blobs.get(key, range);
  if (!object) throw new TransportFailure('PROVIDER_UNAVAILABLE');
  const length = range ? range.endInclusive - range.start + 1 : bytes;
  if (deps.signal?.aborted || object.bytes !== bytes || object.returnedBytes !== length ||
    (object.sha256 !== null && object.sha256 !== sha256)) {
    void object.body.cancel().catch(() => {});
    if (deps.signal?.aborted) throw new TransportFailure('BACKPRESSURE');
    corrupt();
  }
  return object.body;
}

async function loadDigests(deps: Pick<DriveDeps, 'blobs' | 'signal'>, manifest: ChunkManifest): Promise<Buffer> {
  const bytes = manifest.chunkCount * digestBytes;
  const body = await openBody(deps, manifest.objectKey, bytes, manifest.manifestSha256);
  const hashes = Buffer.alloc(bytes);
  const reader = body.getReader();
  let offset = 0;
  try {
    for (;;) {
      const part = await reader.read();
      if (deps.signal?.aborted) throw new TransportFailure('BACKPRESSURE');
      if (part.done) break;
      if (part.value.byteLength > bytes - offset) corrupt();
      hashes.set(part.value, offset);
      offset += part.value.byteLength;
    }
    if (offset !== bytes || createHash('sha256').update(hashes).digest('hex') !== manifest.manifestSha256) corrupt();
    return hashes;
  } finally {
    void reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

export function createManifestWriter(deps: Pick<DriveDeps, 'blobs' | 'signal'>, spaceId: string): {
  update(chunk: Uint8Array): Promise<void>; finish(sha256: string): Promise<ChunkManifest>;
} {
  const digests: Buffer[] = [];
  let remaining = chunkBytes;
  let hash = createHash('sha256');
  let finished = false;
  return {
    async update(chunk) {
      if (finished) throw new TransportFailure('CONFLICT');
      let offset = 0;
      while (offset < chunk.byteLength) {
        const length = Math.min(remaining, chunk.byteLength - offset);
        hash.update(chunk.subarray(offset, offset + length));
        offset += length;
        remaining -= length;
        if (remaining === 0) {
          digests.push(hash.digest());
          hash = createHash('sha256');
          remaining = chunkBytes;
        }
      }
    },
    async finish(sha256) {
      if (finished) throw new TransportFailure('CONFLICT');
      if (!digestPattern.test(sha256)) throw new TransportFailure('INVALID_ARGUMENT');
      if (deps.signal?.aborted) throw new TransportFailure('BACKPRESSURE');
      finished = true;
      if (remaining !== chunkBytes) digests.push(hash.digest());
      const content = Buffer.concat(digests);
      const manifestSha256 = createHash('sha256').update(content).digest('hex');
      const objectKey = `drive/${encodeURIComponent(spaceId)}/manifests/${sha256}/${manifestSha256}`;
      const manifest = { spaceId, sha256, objectKey, manifestSha256, chunkBytes, chunkCount: digests.length };
      const options = { bytes: content.byteLength, sha256: manifestSha256, contentType: 'application/octet-stream',
        ifAbsent: true, signal: deps.signal };
      try {
        const stored = await deps.blobs.put(objectKey, content, options);
        if (stored.bytes !== options.bytes || stored.sha256 !== manifestSha256) corrupt();
      } catch (error) {
        if ((error as { code?: unknown })?.code !== 'STORAGE_PRECONDITION_FAILED') throw error;
        await loadDigests(deps, manifest);
      }
      return manifest;
    }
  };
}

export async function readVerifiedRange(deps: DriveDeps, blob: DriveBlob, manifest: ChunkManifest,
  range: ByteRange): Promise<ReadableStream<Uint8Array>> {
  const { start, endInclusive } = range;
  if (!Number.isSafeInteger(blob.bytes) || !Number.isSafeInteger(start) || !Number.isSafeInteger(endInclusive) ||
    start < 0 || endInclusive < start || endInclusive >= blob.bytes) throw new TransportFailure('INVALID_ARGUMENT');
  if (manifest.spaceId !== blob.spaceId || manifest.sha256 !== blob.sha256 ||
    manifest.manifestSha256 !== blob.manifestSha256 || !digestPattern.test(manifest.manifestSha256) ||
    manifest.chunkBytes !== chunkBytes || manifest.chunkCount !== Math.ceil(blob.bytes / chunkBytes)) corrupt();

  const hashes = await loadDigests(deps, manifest);
  let index = Math.floor(start / chunkBytes);
  let from = index * chunkBytes;
  const end = Math.min(blob.bytes, (Math.floor(endInclusive / chunkBytes) + 1) * chunkBytes);
  const body = await openBody(deps, blob.objectKey, blob.bytes, blob.sha256, { start: from, endInclusive: end - 1 });
  let chunk: Buffer | undefined;
  let filled = 0;
  return body.pipeThrough(new TransformStream<Uint8Array, Uint8Array>({
    transform(part, controller) {
      if (deps.signal?.aborted) throw new TransportFailure('BACKPRESSURE');
      let offset = 0;
      while (offset < part.byteLength) {
        if (from >= end) corrupt();
        chunk ??= Buffer.alloc(Math.min(chunkBytes, blob.bytes - from));
        const length = Math.min(chunk.byteLength - filled, part.byteLength - offset);
        chunk.set(part.subarray(offset, offset + length), filled);
        offset += length;
        filled += length;
        if (filled !== chunk.byteLength) continue;
        const expected = hashes.subarray(index * digestBytes, (index + 1) * digestBytes);
        if (!createHash('sha256').update(chunk).digest().equals(expected)) corrupt();
        controller.enqueue(chunk.subarray(Math.max(0, start - from), Math.min(chunk.byteLength, endInclusive - from + 1)));
        from += chunk.byteLength;
        index++;
        chunk = undefined;
        filled = 0;
      }
    },
    flush() {
      if (deps.signal?.aborted) throw new TransportFailure('BACKPRESSURE');
      if (from !== end) corrupt();
    }
  }));
}
