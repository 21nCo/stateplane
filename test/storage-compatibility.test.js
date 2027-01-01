import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { R2BlobStore } from '../packages/storage/dist/index.js';
import { R2BlobStore as DirectR2Store } from './fixtures/direct-r2-store.js';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const order = (a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b));
const text = async object => Buffer.from(await new Response(object.body).arrayBuffer()).toString();

// One bucket for both stores. It takes a listing by start key or by prefix and cursor, as R2 does.
class Bucket {
  objects = new Map();
  async put(key, body, { sha256, httpMetadata } = {}) {
    const bytes = Buffer.from(await new Response(body).arrayBuffer());
    if (sha256 !== undefined && sha256 !== sha(bytes)) throw new Error('Checksum mismatch');
    this.objects.set(key, { bytes, sha256, httpMetadata });
    return this.head(key);
  }
  async head(key) {
    const object = this.objects.get(key);
    return object ? { size: object.bytes.length, httpMetadata: object.httpMetadata,
      checksums: object.sha256 ? { sha256: new Uint8Array(Buffer.from(object.sha256, 'hex')).buffer } : {} } : null;
  }
  async get(key, { range } = {}) {
    const object = this.objects.get(key);
    const bytes = range ? object?.bytes.subarray(range.offset, range.offset + range.length) : object?.bytes;
    return object ? { ...await this.head(key), body: new Blob([bytes]).stream() } : null;
  }
  async delete(key) { this.objects.delete(key); }
  async createMultipartUpload() { throw new Error('Unexpected multipart upload'); }
  async list({ startAfter = '', prefix = '', cursor, limit = 1000 } = {}) {
    const after = cursor === undefined ? startAfter : Buffer.from(cursor, 'base64url').toString();
    const keys = [...this.objects.keys()].filter(key => key.startsWith(prefix) && order(key, after) > 0).sort(order);
    const objects = keys.slice(0, limit).map(key => ({ key }));
    return keys.length > limit
      ? { objects, truncated: true, cursor: Buffer.from(keys[limit - 1]).toString('base64url') } : { objects, truncated: false };
  }
}

const files = [
  ['originals/c3BfYQ/upl_1/att_1', 'an original', 'text/plain'],
  ['staging/c3BfYQ/upl_1/att_1', 'a staged upload', 'application/octet-stream'],
  ['originals/c3BfYQ/upl_2/att_2', '', 'text/markdown'],
  ['originals/c3BfYQ/upl_3/é', 'größer', undefined]
];

for (const [name, Writer, Reader] of [
  ['files the direct binding store wrote are read, listed and deleted through the storage adapter', DirectR2Store, R2BlobStore],
  ['files written through the storage adapter are read, listed and deleted by the direct binding store', R2BlobStore, DirectR2Store]
]) test(name, async () => {
  const bucket = new Bucket();
  const writer = new Writer(bucket);
  const reader = new Reader(bucket);
  for (const [key, content, contentType] of files) {
    const bytes = Buffer.from(content);
    const expected = { bytes: bytes.length, sha256: sha(bytes) };
    assert.deepEqual(await writer.put(key, new Blob([bytes]).stream(), { ...expected, contentType }), expected);
    assert.deepEqual(await reader.head(key), expected);
    const read = await reader.get(key);
    assert.deepEqual([read.bytes, read.sha256, await text(read)], [expected.bytes, expected.sha256, content]);
  }
  // A write without an expected digest keeps no checksum, which both stores report as null.
  await writer.put('reconcile/sweep-cursor', Buffer.from('x'), { bytes: 1, contentType: 'text/plain' });
  assert.deepEqual(await reader.head('reconcile/sweep-cursor'), { bytes: 1, sha256: null });

  const keys = [...files.map(([key]) => key), 'reconcile/sweep-cursor'].sort(order);
  const listed = [];
  for (let page = { done: false }; !page.done;) {
    page = await reader.list(listed.at(-1) ?? '', 2);
    listed.push(...page.keys);
  }
  assert.deepEqual(listed, keys);
  assert.deepEqual(await reader.list(listed.at(-1), 2), { keys: [], done: true });

  for (const key of keys) {
    await reader.delete(key);
    assert.equal(await writer.head(key), null);
    assert.equal(await writer.get(key), null);
  }
  assert.equal(bucket.objects.size, 0);
});

test('both stores leave the same object in the bucket', async () => {
  const buckets = [new Bucket(), new Bucket()];
  const stores = [new DirectR2Store(buckets[0]), new R2BlobStore(buckets[1])];
  for (const store of stores) for (const [key, content, contentType] of files) {
    const bytes = Buffer.from(content);
    await store.put(key, bytes, { bytes: bytes.length, sha256: sha(bytes), contentType });
  }
  assert.deepEqual(buckets[1].objects, buckets[0].objects);
});

test('the direct binding store starts a pass over from a position stored by the paged sweep', async () => {
  const bucket = new Bucket();
  const store = new R2BlobStore(bucket);
  for (const [key] of files) await store.put(key, Buffer.from('x'), { bytes: 1 });
  const { cursor } = await store.listPrefix('', 2);
  const page = await new DirectR2Store(bucket).list(JSON.stringify([cursor, '']), 10);
  assert.deepEqual(page, { keys: files.map(([key]) => key).sort(order), done: true });
});
