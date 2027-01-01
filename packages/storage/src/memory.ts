import { createHash } from 'node:crypto';
import type { R2BucketBinding } from '@superfunctions/storage-r2';
import { R2BlobStore } from './originals.js';

type Input = Uint8Array | ReadableStream<Uint8Array>;
type WriteOptions = NonNullable<Parameters<R2BucketBinding['put']>[2]> & { sha256?: string; onlyIf?: Headers };
type Part = { partNumber: number; etag: string };
interface Upload { key: string; parts: Map<number, { etag: string; bytes: Uint8Array }> }
interface Stored { bytes: Uint8Array; httpEtag: string; sha256?: ArrayBuffer }

const collect = async (body: Input) => body instanceof Uint8Array
  ? new Uint8Array(body) : new Uint8Array(await new Response(body).arrayBuffer());
const checksum = (bytes: Uint8Array) => createHash('sha256').update(bytes).digest('hex');
const compare = (a: string, b: string) => Buffer.compare(Buffer.from(a), Buffer.from(b));

/** In-memory binding for tests. All consumers use the real binding adapter. */
class MemoryBucket implements R2BucketBinding {
  private readonly objects = new Map<string, Stored>();
  private readonly uploads = new Map<string, Upload>();
  private sequence = 0;

  private metadata(object: Stored) {
    return { size: object.bytes.length, httpEtag: object.httpEtag, uploaded: new Date(0),
      checksums: { sha256: object.sha256 } };
  }

  async put(key: string, body: Input, options: WriteOptions = {}) {
    const bytes = await collect(body);
    const digest = checksum(bytes);
    if (options.sha256 !== undefined && digest !== options.sha256) throw new Error('Checksum mismatch');
    if (options.onlyIf?.get('If-None-Match') === '*' && this.objects.has(key)) return null;
    const object = { bytes, httpEtag: `"${digest}"`,
      sha256: options.sha256 ? new Uint8Array(Buffer.from(options.sha256, 'hex')).buffer : undefined };
    this.objects.set(key, object);
    return this.metadata(object);
  }

  async head(key: string) {
    const object = this.objects.get(key);
    return object ? this.metadata(object) : null;
  }

  async get(key: string, options?: { range?: { offset: number; length: number } }) {
    const object = this.objects.get(key);
    if (!object) return null;
    const range = options?.range;
    const bytes = range ? object.bytes.subarray(range.offset, range.offset + range.length) : object.bytes;
    return { ...this.metadata(object), body: new Blob([new Uint8Array(bytes)]).stream() };
  }

  async delete(key: string) { this.objects.delete(key); }

  async list({ prefix = '', cursor, limit = 1000 }: { prefix?: string; cursor?: string; limit?: number }) {
    const keys = [...this.objects.keys()].filter(name =>
      name.startsWith(prefix) && (cursor === undefined || compare(name, cursor) > 0)).sort(compare);
    const objects = keys.slice(0, limit).map(key => ({ key }));
    return keys.length > limit ? { objects, truncated: true as const, cursor: keys[limit - 1] }
      : { objects, truncated: false as const };
  }

  async createMultipartUpload(key: string) {
    const uploadId = `test-upload-${++this.sequence}`;
    this.uploads.set(uploadId, { key, parts: new Map() });
    return this.resumeMultipartUpload(key, uploadId);
  }

  resumeMultipartUpload(key: string, uploadId: string) {
    const active = () => {
      const upload = this.uploads.get(uploadId);
      if (upload?.key !== key) throw new Error('The specified multipart upload does not exist. (10024)');
      return upload;
    };
    return {
      uploadId,
      uploadPart: async (partNumber: number, body: Input) => {
        const bytes = await collect(body);
        const etag = checksum(bytes);
        active().parts.set(partNumber, { bytes, etag });
        return { partNumber, etag };
      },
      complete: async (parts: Part[]) => {
        const upload = active();
        const chunks = parts.map(({ partNumber, etag }) => {
          const part = upload.parts.get(partNumber);
          if (!part || part.etag !== etag) throw new Error('Missing or replaced part');
          return part.bytes;
        });
        // Multipart completion does not give R2 a whole-object checksum.
        const bytes = Buffer.concat(chunks);
        this.objects.set(key, { bytes, httpEtag: `"${checksum(bytes)}"` });
        this.uploads.delete(uploadId);
      },
      abort: async () => {
        active();
        this.uploads.delete(uploadId);
      }
    };
  }
}

export class MemoryBlobStore extends R2BlobStore {
  constructor() { super(new MemoryBucket()); }
}
