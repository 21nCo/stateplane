import { createHash } from 'node:crypto';
import { createR2StorageAdapter } from '@superfunctions/storage-r2';
import type { R2CheckedWriteBinding, R2ObjectStat, R2StorageAdapter } from '@superfunctions/storage-r2';
import { BlobWriteError } from '@stateplane/application';
import type { BlobHead, BlobWrite, ByteRange, RangedBlobBody, RangedBlobStore } from '@stateplane/application';

export type OriginalWrite = BlobWrite & { ifAbsent?: boolean };
const head = (object: R2ObjectStat): BlobHead => ({ bytes: object.size, sha256: object.sha256 ?? null });

function missing(error: unknown): null {
  if ((error as { code?: unknown })?.code === 'STORAGE_NOT_FOUND') return null;
  throw error;
}

// The adapter reports whole-object metadata even on a range. Refuse a binding
// that ignored the range, including a short or overlong stream.
function exactSlice(body: ReadableStream<Uint8Array>, bytes: number): ReadableStream<Uint8Array> {
  let remaining = bytes;
  return body.pipeThrough(new TransformStream<Uint8Array, Uint8Array>({
    transform(chunk, controller) {
      remaining -= chunk.byteLength;
      if (remaining < 0) throw new Error('Oversized original range');
      controller.enqueue(chunk);
    },
    flush() { if (remaining) throw new Error('Incomplete original range'); }
  }));
}

/** Reject invalid grant metadata and release a stream if the request already ended. */
function validateWrite(body: ReadableStream<Uint8Array> | Uint8Array, { bytes, sha256, signal }: OriginalWrite) {
  if (!Number.isSafeInteger(bytes) || bytes < 0 || (sha256 !== undefined && !/^[0-9a-f]{64}$/.test(sha256)))
    throw new RangeError('Invalid blob write');
  if (signal?.aborted) {
    if (!(body instanceof Uint8Array)) void body.cancel().catch(() => {});
    throw new BlobWriteError('deadline');
  }
}

/** One cell's originals. Only binding mode supports the required atomic writes. */
export class R2BlobStore implements RangedBlobStore {
  readonly adapter: R2StorageAdapter;

  constructor(bucket: R2CheckedWriteBinding | R2StorageAdapter) {
    const adapter = 'capabilities' in bucket ? bucket : createR2StorageAdapter({ binding: bucket, checkedWrites: true });
    if (!adapter.capabilities.storedChecksums || !adapter.capabilities.conditionalWrites ||
      !adapter.putObject || !adapter.getObject || !adapter.capabilities.listObjects || !adapter.listObjects)
      throw new Error('Originals require a checksum-aware R2 binding with conditional writes and listing');
    this.adapter = adapter;
  }

  async put(key: string, body: ReadableStream<Uint8Array> | Uint8Array, options: OriginalWrite):
    Promise<{ sha256: string; bytes: number }> {
    const { bytes, sha256, contentType, ifAbsent, signal } = options;
    validateWrite(body, options);
    const source = body instanceof Uint8Array ? new Blob([new Uint8Array(body)]).stream() : body;
    const hash = createHash('sha256');
    let remaining = bytes;
    let digest: string | undefined;
    // The adapter supplies the fixed-length stream. Check the product's grant
    // before EOF and retain its refusal reason even if the provider masks it.
    const reader = source.getReader();
    let failure: BlobWriteError | undefined;
    let cancelled = false;
    const checked = new ReadableStream<Uint8Array>({
      async pull(controller) {
        try {
          const next = await reader.read();
          if (cancelled) return;
          if (signal?.aborted) throw new BlobWriteError('deadline');
          if (next.done) {
            if (remaining) throw new BlobWriteError('length');
            digest = hash.digest('hex');
            if (sha256 !== undefined && sha256 !== digest) throw new BlobWriteError('digest');
            controller.close();
            return;
          }
          if (!(next.value instanceof Uint8Array)) throw new BlobWriteError('interrupted');
          remaining -= next.value.byteLength;
          if (remaining < 0) throw new BlobWriteError('length');
          hash.update(next.value);
          controller.enqueue(next.value);
        } catch (error) {
          failure = error instanceof BlobWriteError ? error : new BlobWriteError('interrupted', { cause: error });
          throw failure;
        }
      },
      cancel(reason) {
        // Provider cancellation may end a pending read. It is not a short upload.
        cancelled = true;
        void reader.cancel(reason).catch(() => {});
      }
    }, { highWaterMark: 0 });

    // Once the body has ended, cancellation cannot prevent a late write.
    // Return at the grant deadline so the attempt ledger can reconcile it.
    let abandon!: (reason: BlobWriteError) => void;
    const abandoned = new Promise<never>((_, reject) => { abandon = reject; });
    const abort = () => abandon(new BlobWriteError('deadline'));
    signal?.addEventListener('abort', abort, { once: true });
    try {
      const pending = this.adapter.putObject!({ key, body: checked, bytes, sha256, contentType, ifAbsent });
      const stored = await Promise.race([pending, abandoned]);
      if (signal?.aborted) throw new BlobWriteError('deadline');
      if (digest === undefined || stored.size !== bytes || (stored.sha256 !== undefined && stored.sha256 !== digest))
        throw new Error('Blob store did not confirm the write');
      return { sha256: digest, bytes };
    } catch (error) {
      void reader.cancel(error).catch(() => {});
      if (signal?.aborted) throw new BlobWriteError('deadline', { cause: error });
      throw failure ?? error;
    } finally {
      signal?.removeEventListener('abort', abort);
      reader.releaseLock();
    }
  }

  async head(key: string): Promise<BlobHead | null> {
    const object = await this.adapter.statObject({ key }).catch(missing);
    return object && head(object);
  }

  async get(key: string, range?: ByteRange): Promise<RangedBlobBody | null> {
    const slice = range && { start: range.start, endInclusive: range.endInclusive };
    if (slice && (!Number.isSafeInteger(slice.start) || slice.start < 0 ||
      !Number.isSafeInteger(slice.endInclusive) || slice.endInclusive < slice.start ||
      slice.endInclusive === Number.MAX_SAFE_INTEGER)) throw new RangeError('Invalid original range');
    const object = await this.adapter.getObject!({ key, range: slice }).catch(missing);
    if (!object) return null;
    if (!Number.isSafeInteger(object.size) || object.size < 0 || (slice && slice.endInclusive >= object.size)) {
      void object.body.cancel().catch(() => {});
      throw new RangeError('Invalid original size or range');
    }
    const returnedBytes = slice ? slice.endInclusive - slice.start + 1 : object.size;
    return { ...head(object), returnedBytes, body: slice ? exactSlice(object.body, returnedBytes) : object.body };
  }

  async delete(key: string): Promise<void> { await this.adapter.deleteObject({ key }); }

  async listPrefix(prefix: string, limit: number, cursor?: string): Promise<{ keys: string[]; cursor?: string }> {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 1000) throw new RangeError('Invalid listing limit');
    const page = await this.adapter.listObjects!({ prefix, limit, cursor });
    if (page.keys.some(name => !name.startsWith(prefix)) ||
      (page.cursor !== undefined && (!page.cursor || page.cursor === cursor)))
      throw new Error('Invalid originals listing');
    return page;
  }

  /** The application keyset port takes a key. R2 cursors are opaque, never keys. */
  async list(startAfter: string, limit: number): Promise<{ keys: string[]; done: boolean }> {
    if (!Number.isSafeInteger(limit) || limit < 1) throw new RangeError('Invalid listing limit');
    const keys: string[] = [];
    const after = Buffer.from(startAfter);
    let cursor: string | undefined;
    do {
      const page = await this.listPrefix('', 1000, cursor);
      for (const key of page.keys) {
        if (Buffer.compare(Buffer.from(key), after) <= 0) continue;
        if (keys.length === limit) return { keys, done: false };
        keys.push(key);
      }
      cursor = page.cursor;
    } while (cursor);
    return { keys, done: true };
  }
}

export function createOriginals(adapter: R2StorageAdapter): R2BlobStore {
  return new R2BlobStore(adapter);
}
