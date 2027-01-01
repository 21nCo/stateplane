import type { ProxyMultipart, R2StorageAdapter } from '@superfunctions/storage-r2';
import type { MemoryBlobStore } from './memory.js';

/** Each part, completion and abort resumes by key and provider ID, including in a new Worker. */
export function createMultipart(adapter: R2StorageAdapter): ProxyMultipart {
  if (!adapter.capabilities.proxyMultipart || !adapter.proxyMultipart)
    throw new Error('Drive requires a resumable R2 binding');
  const multipart = adapter.proxyMultipart;
  return { ...multipart, async abort(key, uploadId) {
    try { await multipart.abort(key, uploadId); }
    catch (error) {
      // R2 accepts a second abort, and answers 10024 (NoSuchUpload) for an upload it does not know. Nothing is left to abort.
      if (!/\(10024\)|NoSuchUpload/.test(String(error))) throw error;
    }
  } };
}

export function createMemoryMultipart(store: MemoryBlobStore): ProxyMultipart {
  return createMultipart(store.adapter);
}
