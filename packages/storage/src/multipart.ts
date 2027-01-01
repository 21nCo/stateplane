import type { ProxyMultipart, R2StorageAdapter } from '@superfunctions/storage-r2';
import type { MemoryBlobStore } from './memory.js';

/** Each part, completion and abort resumes by key and provider ID, including in a new Worker. */
export function createMultipart(adapter: R2StorageAdapter): ProxyMultipart {
  if (!adapter.capabilities.proxyMultipart || !adapter.proxyMultipart)
    throw new Error('Drive requires a resumable R2 binding');
  return adapter.proxyMultipart;
}

export function createMemoryMultipart(store: MemoryBlobStore): ProxyMultipart {
  return createMultipart(store.adapter);
}
