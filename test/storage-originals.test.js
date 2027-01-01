import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { BlobWriteError } from '../packages/application/dist/index.js';
import { createMemoryMultipart, createMultipart, createOriginals, MemoryBlobStore, R2BlobStore }
  from '../packages/storage/dist/index.js';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const stream = bytes => new Blob([bytes]).stream();
const read = async object => Buffer.from(await new Response(object.body).arrayBuffer());

// Independent fake with opaque cursors. Record binding arguments to distinguish a
// provider range from a client-side slice and an atomic create from a prior head.
class Bucket {
  objects = new Map();
  reads = [];
  writes = [];
  async put(key, body, options) {
    this.writes.push(options);
    const bytes = Buffer.from(await new Response(body).arrayBuffer());
    if (options.onlyIf?.get('If-None-Match') === '*' && this.objects.has(key)) return null;
    if (options.sha256 !== undefined) assert.equal(options.sha256, sha(bytes));
    const metadata = { size: bytes.length, checksums: { sha256: options.sha256
      ? Uint8Array.from(Buffer.from(options.sha256, 'hex')).buffer : undefined } };
    this.objects.set(key, { metadata, bytes });
    return metadata;
  }
  async head(key) { return this.objects.get(key)?.metadata ?? null; }
  async get(key, options) {
    this.reads.push(options);
    const item = this.objects.get(key);
    if (!item) return null;
    const { offset = 0, length = item.bytes.length } = options?.range ?? {};
    return { ...item.metadata, body: stream(item.bytes.subarray(offset, offset + length)) };
  }
  async delete(key) { this.objects.delete(key); }
  async list({ prefix, cursor, limit }) {
    const names = [...this.objects.keys()].sort().filter(name => name.startsWith(prefix));
    const start = cursor ? Number(cursor.slice('page-'.length)) : 0;
    const end = start + Math.min(2, limit);
    const objects = names.slice(start, end).map(key => ({ key }));
    return end < names.length ? { objects, truncated: true, cursor: `page-${end}` } : { objects, truncated: false };
  }
  async createMultipartUpload() { throw new Error('Not configured'); }
}

for (const [label, create] of [
  ['memory', () => new MemoryBlobStore()],
  ['Workers binding', () => new R2BlobStore(new Bucket())]
]) {
  test(`${label} stores verified originals, serves exact slices and refuses overwrites atomically`, async () => {
    const store = create();
    const key = 'originals/example';
    assert.equal(await store.head(key), null);
    assert.equal(await store.get(key), null);
    const bytes = Buffer.alloc(3 * 1024 * 1024);
    bytes.write('boundary', 1024 * 1024 - 4);
    const expected = { bytes: bytes.length, sha256: sha(bytes) };
    assert.deepEqual(await store.put(key, stream(bytes), { ...expected, ifAbsent: true }), expected);
    assert.deepEqual(await store.head(key), expected);
    await assert.rejects(store.put(key, Buffer.from('other'), { bytes: 5, sha256: sha('other'), ifAbsent: true }),
      { code: 'STORAGE_PRECONDITION_FAILED' });
    for (const [start, endInclusive] of [[0, 0], [1024 * 1024 - 4, 1024 * 1024 + 3], [bytes.length - 5, bytes.length - 1]]) {
      const { body, ...metadata } = await store.get(key, { start, endInclusive });
      assert.deepEqual(metadata, { ...expected, returnedBytes: endInclusive - start + 1 });
      assert.deepEqual(await read({ body }), bytes.subarray(start, endInclusive + 1));
    }
    for (const [start, endInclusive] of [[-1, 1], [0, bytes.length], [2, 1], [1.5, 2], [0, 2 ** 53]])
      await assert.rejects(store.get(key, { start, endInclusive }), RangeError);
    const whole = await store.get(key);
    assert.equal(whole.returnedBytes, bytes.length);
    assert.deepEqual(await read(whole), bytes);
    await store.delete(key);
    await store.delete(key);
    assert.equal(await store.get(key), null);
  });

  test(`${label} rejects failed writes without publishing bytes and pages only the selected prefix`, async () => {
    const store = create();
    for (const [reason, body, options] of [
      ['digest', stream('a'), { bytes: 1, sha256: sha('b') }],
      ['length', stream('a'), { bytes: 2 }],
      ['length', stream('ab'), { bytes: 1 }],
      ['interrupted', new ReadableStream({ pull(controller) { controller.error(new Error('interrupted')); } }), { bytes: 1 }],
      ['deadline', stream('a'), { bytes: 1, signal: AbortSignal.abort() }]
    ]) {
      await assert.rejects(store.put('failed', body, options), error => error instanceof BlobWriteError && error.reason === reason);
      assert.equal(await store.head('failed'), null);
    }
    for (const key of ['drive/a', 'originals/b', 'originals/a', 'staging/a'])
      await store.put(key, Buffer.alloc(0), { bytes: 0, sha256: sha('') });
    const page = await store.listPrefix('originals/', 1);
    assert.deepEqual(page.keys, ['originals/a']);
    assert.ok(page.cursor);
    assert.deepEqual(await store.listPrefix('originals/', 1, page.cursor), { keys: ['originals/b'] });
    assert.deepEqual(await store.list('drive/a', 2), { keys: ['originals/a', 'originals/b'], done: false });
    assert.deepEqual(await store.list('originals/b', 2), { keys: ['staging/a'], done: true });
  });
}

test('binding receives the digest, condition and exact offsets, and an ignored or truncated range fails', async () => {
  const bucket = new Bucket();
  const store = createOriginals(new R2BlobStore(bucket).adapter);
  await store.put('file', Buffer.from('abcdef'), { sha256: sha('abcdef'), bytes: 6, ifAbsent: true });
  assert.equal(bucket.writes[0].onlyIf.get('If-None-Match'), '*');
  assert.equal(bucket.writes[0].sha256, sha('abcdef'));
  const range = { start: 1, endInclusive: 2 };
  assert.equal((await read(await store.get('file', range))).toString(), 'bc');
  assert.deepEqual(bucket.reads, [{ range: { offset: 1, length: 2 } }]);
  for (const value of ['abcdef', 'b']) {
    bucket.get = async key => ({ ...await bucket.head(key), body: stream(value) });
    await assert.rejects(read(await store.get('file', range)), /original range/);
  }
  assert.throws(() => createMultipart(store.adapter), /resumable/);
});

test('Drive resumes by key and ID, replaces retried parts, verifies receipts and discards aborted bytes', async () => {
  const store = new MemoryBlobStore();
  const key = 'drive/staging/upload';
  const first = createMemoryMultipart(store);
  const { uploadId } = await first.begin(key, 'text/plain');
  const old = await first.putPart(key, uploadId, 1, stream('old'), 3);
  const resumed = createMultipart(store.adapter);
  await assert.rejects(resumed.putPart(key, uploadId, 1, stream('short'), 6));
  const part = await resumed.putPart(key, uploadId, 1, stream('new'), 3);
  await assert.rejects(resumed.complete('different', uploadId, [part]));
  await assert.rejects(resumed.complete(key, uploadId, [old]));
  await assert.rejects(resumed.complete(key, uploadId, [{ ...part, partNumber: 2 }]));
  assert.equal(await store.head(key), null);
  await resumed.complete(key, uploadId, [part]);
  assert.deepEqual(await store.head(key), { bytes: 3, sha256: null });
  assert.equal((await read(await store.get(key))).toString(), 'new');
  await assert.rejects(first.complete(key, uploadId, [part]));
  const other = await first.begin('cancelled');
  const pending = await first.putPart('cancelled', other.uploadId, 1, stream('discard'), 7);
  await resumed.abort('cancelled', other.uploadId);
  await assert.rejects(first.complete('cancelled', other.uploadId, [pending]));
  assert.equal(await store.head('cancelled'), null);
});
