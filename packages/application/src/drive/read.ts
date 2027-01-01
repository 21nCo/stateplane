import { createHash } from 'node:crypto';
import { resolveDownloadRange } from '@filefn/server/range';
import type { NodeRef, VerifiedCredential } from '@stateplane/contracts';
import { TransportFailure } from '../errors.js';
import { driveScope } from './deps.js';
import type { DriveDeps } from './deps.js';
import { readVerifiedRange } from './manifest.js';
import { driveText } from './mutation.js';
import type { DriveServices } from './service.js';
import type { DriveBlob, DriveScope } from './types.js';

const pendingRetrySeconds = 5;

function checkedRef(ref: NodeRef): NodeRef {
  return { collectionId: driveText(ref.collectionId), nodeId: driveText(ref.nodeId) };
}

async function readWhole(deps: DriveDeps, blob: DriveBlob): Promise<ReadableStream<Uint8Array>> {
  if (deps.signal?.aborted) throw new TransportFailure('BACKPRESSURE');
  const content = await deps.blobs.get(blob.objectKey);
  if (!content) throw new TransportFailure('PROVIDER_UNAVAILABLE');
  if (deps.signal?.aborted || content.bytes !== blob.bytes || content.returnedBytes !== blob.bytes ||
    (content.sha256 !== null && content.sha256 !== blob.sha256)) {
    void content.body.cancel().catch(() => {});
    if (deps.signal?.aborted) throw new TransportFailure('BACKPRESSURE');
    throw new TransportFailure('DIGEST_MISMATCH');
  }
  const hash = createHash('sha256');
  let remaining = blob.bytes;
  return content.body.pipeThrough(new TransformStream<Uint8Array, Uint8Array>({
    transform(chunk, controller) {
      if (deps.signal?.aborted) throw new TransportFailure('BACKPRESSURE');
      remaining -= chunk.byteLength;
      if (remaining < 0) throw new TransportFailure('DIGEST_MISMATCH');
      hash.update(chunk);
      controller.enqueue(chunk);
    },
    flush() {
      if (deps.signal?.aborted) throw new TransportFailure('BACKPRESSURE');
      if (remaining !== 0 || hash.digest('hex') !== blob.sha256) throw new TransportFailure('DIGEST_MISMATCH');
    }
  }));
}

export function createDriveRead(deps: DriveDeps): Pick<DriveServices, 'read' | 'versions'> {
  const scope = (a: VerifiedCredential, s: string, ref: NodeRef) =>
    driveScope(deps, a, s, [{ collectionId: ref.collectionId, capability: 'files:read' }], 'read');
  /** Storage was open for a while. The rights, the placement, the file and the version must still hold before bytes go out.
   * A newer version does not void the read. */
  async function confirmed(access: DriveScope, ref: NodeRef, generation: number, number: number, sha256: string,
    body: ReadableStream<Uint8Array>): Promise<ReadableStream<Uint8Array>> {
    try {
      await deps.store.transaction(access, async tx => {
        if (tx.scope.placementGeneration !== generation) throw new TransportFailure('STALE_PLACEMENT');
        const version = await tx.version(ref, number);
        if (!version) throw new TransportFailure('NOT_FOUND');
        if (version.state !== 'verified' || version.sha256 !== sha256) throw new TransportFailure('DIGEST_MISMATCH');
      });
      return body;
    } catch (error) {
      void body.cancel().catch(() => {});
      throw error;
    }
  }
  return {
    async read(a, s, n, options) {
      const ref = checkedRef(n);
      const { version: requested, range: header = null, ifRange = null, head = false } = options;
      if (requested !== undefined && (!Number.isSafeInteger(requested) || requested < 1))
        throw new TransportFailure('INVALID_ARGUMENT');
      const access = scope(a, s, ref);
      const { metadata, plan, blob, manifest, generation } = await deps.store.transaction(access, async tx => {
        const node = await tx.node(ref);
        if (node?.kind !== 'file') throw new TransportFailure('NOT_FOUND');
        const selected = requested ?? node.verifiedVersion ?? node.headVersion;
        const version = selected === null ? null : await tx.version(ref, selected);
        if (!version) throw new TransportFailure('NOT_FOUND');
        if (version.state === 'pending')
          throw Object.assign(new TransportFailure('VERSION_PENDING', true),
            { details: { version: version.version, retryAfterSeconds: pendingRetrySeconds } });
        if (version.state === 'failed')
          throw Object.assign(new TransportFailure('VERSION_FAILED'), { details: { version: version.version } });
        const { bytes, sha256, mimeType } = version;
        const blob = await tx.blob(sha256);
        if (!blob || blob.spaceId !== tx.scope.spaceId || blob.sha256 !== sha256 ||
          !Number.isSafeInteger(bytes) || bytes < 0 || blob.bytes !== bytes ||
          (blob.storeChecksum !== null && blob.storeChecksum !== sha256)) throw new TransportFailure('DIGEST_MISMATCH');
        const metadata = { bytes, sha256, mimeType, version: version.version, revision: node.revision };
        const plan = resolveDownloadRange({ range: header, ifRange, etag: `"${sha256}"`, size: bytes });
        const manifest = plan.status === 206 && !head ? await tx.manifest(sha256) : null;
        return { metadata, plan, blob, manifest, generation: tx.scope.placementGeneration };
      });
      const confirm = (body: ReadableStream<Uint8Array>) =>
        confirmed(access, ref, generation, metadata.version, metadata.sha256, body);
      if (plan.status === 416) return { ...metadata, status: 416, range: null };
      if (plan.status === 200) return head ? { ...metadata, status: 200, range: null } :
        { ...metadata, status: 200, range: null, body: await confirm(await readWhole(deps, blob)) };
      const range = { start: plan.start, endInclusive: plan.endInclusive };
      if (head) return { ...metadata, status: 206, range };
      if (!manifest) throw new TransportFailure('DIGEST_MISMATCH');
      return { ...metadata, status: 206, range, body: await confirm(await readVerifiedRange(deps, blob, manifest, range)) };
    },
    async versions(a, s, n, cursor) {
      const ref = checkedRef(n);
      return deps.store.transaction(scope(a, s, ref), tx => tx.versions(ref, cursor));
    }
  };
}
