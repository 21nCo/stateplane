import assert from 'node:assert/strict';
import test from 'node:test';
import { createDriveDeps, createDriveServices } from '../packages/application/dist/index.js';
import { agent, collectionId, memory, owner, seed, setup } from './dgrep-scan.test.js';

const request = { collectionId, parentId: null, mode: 'literal', pattern: 'HIT' };
const empty = { matches: [], skipped: 0, complete: false };

test('grep removes a buffered match when its folder moves during the next read', { timeout: 5_000 }, async () => {
  const spaceId = 'test-grep-moved';
  const store = memory(spaceId);
  const fixture = await seed(store, spaceId);
  const { scan, read } = setup(store, spaceId, fixture);
  const drive = createDriveServices(createDriveDeps({ store, blobs: {}, multipart: {} }));
  const { nodeId } = await drive.mutate(owner, spaceId, { op: 'mkdir', collectionId, parentId: null, name: 'aa',
    idempotencyKey: 'test-mkdir-aa' });
  const result = await scan({ ignoreCase: true }, {}, async (...args) => {
    if (args[2].nodeId === 'bad-utf8') {
      await drive.mutate(owner, spaceId, { op: 'move', collectionId, nodeId: 'a', name: 'a', expectedRevision: 1,
        idempotencyKey: 'test-move-a', to: { collectionId, parentId: nodeId } });
    }
    return read(...args);
  });
  assert.equal(result.complete, false);
  assert.deepEqual(result.matches.map(m => m.path), ['a.txt']);
});

test('grep reauthorizes a capped answer and withholds it if the final check stalls', { timeout: 5_000 }, async t => {
  for (const invalidation of ['revoke', 'stall']) await t.test(invalidation, async () => {
    const spaceId = 'test-grep-' + invalidation;
    const store = memory(spaceId);
    const fixture = await seed(store, spaceId);
    let release;
    const stalled = new Promise(resolve => { release = resolve; });
    let transactions = 0;
    const wrapped = { ...store, async transaction(scope, run) {
      if (++transactions === 4) {
        if (invalidation === 'stall') await stalled;
        else store.revoke(agent.credentialId);
        assert.deepEqual(scope.credential, agent);
        assert.deepEqual(scope.access, [{ collectionId, capability: 'files:read' }]);
      }
      return store.transaction(scope, run);
    } };
    try {
      const { scan } = setup(wrapped, spaceId, fixture);
      assert.deepEqual(await scan({}, { matches: 1, timeoutMs: 350 }), empty);
    } finally { release(); }
  });
});

test('grep cancels the opened stream and limits Drive confirmation to the scan budget', { timeout: 5_000 }, async () => {
  const spaceId = 'test-grep-confirmation';
  const store = memory(spaceId);
  const fixture = await seed(store, spaceId);
  const abort = new AbortController();
  const start = Date.now();
  let release, enter;
  const stalled = new Promise(resolve => { release = resolve; });
  const confirming = new Promise(resolve => { enter = resolve; });
  let opened = false;
  let cancelled = false;
  const { node, bytes } = fixture.get('first');
  const drive = createDriveServices(createDriveDeps({
    store: { ...store, async transaction(scope, run) {
      if (opened) {
        enter(scope);
        await stalled;
      }
      return store.transaction(scope, run);
    } },
    blobs: { async get() {
      opened = true;
      return { bytes: bytes.length, returnedBytes: bytes.length, sha256: node.sha256,
        body: new ReadableStream({ cancel() { cancelled = true; } }) };
    } }, multipart: {}, signal: abort.signal, grepBounds: { timeoutMs: 1_000 }
  }));
  const pending = drive.grep(agent, spaceId, request);
  try {
    const scope = await confirming;
    abort.abort();
    assert.deepEqual(await pending, empty);
    assert.equal(cancelled, true);
    assert.equal(scope.signal.aborted, true);
    assert.ok(scope.deadline < start + 1_000);
  } finally { release(); }
});

test('grep yields while walking a tree of folders with no file reads', { timeout: 5_000 }, async () => {
  const spaceId = 'test-grep-folder-clock';
  const start = Date.now();
  let now = start;
  const folders = Array.from({ length: 800 }, (_, i) => ({ kind: 'folder', name: String(i), nodeId: String(i) }));
  let timer;
  const store = { ...memory(spaceId), async transaction(_scope, run) {
    return run({ async root() { return {}; },
      async ancestors({ parentId }) { return parentId === null ? [] : [folders[Number(parentId)]]; },
      async list({ parentId }, _deleted, cursor) {
        if (parentId !== null) return { items: [], nextCursor: null };
        const offset = Number(cursor ?? 0);
        if (offset === 0) timer = setTimeout(() => { now = start + 1_000; }, 0);
        return { items: folders.slice(offset, offset + 100), nextCursor: offset + 100 < folders.length ? offset + 100 : null };
      }
    });
  } };
  const { scan } = setup(store, spaceId, new Map());
  try {
    assert.deepEqual(await scan({}, { timeoutMs: 1_000 }, undefined, { now: () => now }), empty);
    assert.equal(now, start + 1_000);
  } finally { clearTimeout(timer); }
});

test('grep detects changed blob bytes with the same size and stored checksum', { timeout: 5_000 }, async () => {
  const spaceId = 'test-grep-integrity';
  const store = memory(spaceId);
  const fixture = await seed(store, spaceId);
  const drive = createDriveServices(createDriveDeps({ store, multipart: {}, blobs: { async get(key) {
    const { node, bytes } = [...fixture.values()].find(({ node }) => key === `${spaceId}/${node.sha256}`);
    const corrupt = bytes.slice();
    corrupt[0] ^= 1;
    return { bytes: bytes.length, returnedBytes: bytes.length, sha256: node.sha256, body: new Blob([corrupt]).stream() };
  } } }));
  await assert.rejects(drive.grep(agent, spaceId, request), { code: 'DIGEST_MISMATCH' });
});

test('grep counts only skipped files that the final check still finds in the folder', { timeout: 5_000 }, async t => {
  // The first case has a match and skipped files, the others only skipped files.
  for (const [name, pattern, change] of [['revoke with a match', 'HIT', 'revoke'], ['revoke', 'ABSENT', 'revoke'],
    ['stall', 'ABSENT', 'stall'], ['move', 'ABSENT', 'move']]) await t.test(name, async () => {
    const spaceId = 'test-grep-skipped-' + name.replaceAll(' ', '-');
    const store = memory(spaceId);
    const fixture = await seed(store, spaceId);
    const drive = createDriveServices(createDriveDeps({ store, blobs: {}, multipart: {} }));
    const move = (nodeId, expectedRevision, parentId) => drive.mutate(owner, spaceId, { op: 'move', collectionId, nodeId,
      name: nodeId, expectedRevision, idempotencyKey: `test-move-${nodeId}-${expectedRevision}`,
      to: { collectionId, parentId } });
    for (const id of ['first', 'large', 'nul', 'wrong-mime']) await move(id, 1, 'a');
    let release;
    const stalled = new Promise(resolve => { release = resolve; });
    let scanned;
    let changed = false;
    const wrapped = { ...store, async transaction(scope, run) {
      // The final check is the first transaction with its own signal after the scan started.
      scanned ??= scope.signal;
      if (scope.signal !== scanned && !changed) {
        changed = true;
        if (change === 'revoke') store.revoke(agent.credentialId);
        else if (change === 'stall') await stalled;
        else await move('large', 2, null);
      }
      return store.transaction(scope, run);
    } };
    try {
      const { scan, read } = setup(wrapped, spaceId, fixture);
      const expected = change === 'move' ? { ...empty, skipped: 2 } : empty;
      const result = await scan({ parentId: 'a', pattern }, { timeoutMs: 1_000 }, async (...args) =>
        ({ ...await read(...args), revision: args[2].nodeId === 'inner' ? 1 : 2 }));
      assert.deepEqual(result, expected);
      assert.equal(changed, true);
    } finally { release(); }
  });
});

test('grep gives a read error only for a file that is still in the folder', { timeout: 5_000 }, async t => {
  const failure = code => Object.assign(new Error('test read error for inner'), { code });
  for (const stage of ['open', 'stream']) for (const change of ['none', 'move', 'revoke', 'stall'])
    await t.test(`${stage} ${change}`, async () => {
      const spaceId = `test-grep-error-${stage}-${change}`;
      const store = memory(spaceId);
      const fixture = await seed(store, spaceId);
      const drive = createDriveServices(createDriveDeps({ store, blobs: {}, multipart: {} }));
      let release;
      const stalled = new Promise(resolve => { release = resolve; });
      let failed = false;
      const wrapped = { ...store, async transaction(scope, run) {
        if (failed && change === 'stall') await stalled;
        return store.transaction(scope, run);
      } };
      const { scan, read } = setup(wrapped, spaceId, fixture);
      const error = failure('DIGEST_MISMATCH');
      const pending = scan({ parentId: 'a' }, { timeoutMs: 400 }, async (...args) => {
        const content = await read(...args);
        await content.body.cancel();
        if (change === 'move') await drive.mutate(owner, spaceId, { op: 'move', collectionId, nodeId: 'inner', name: 'inner',
          expectedRevision: 1, idempotencyKey: 'test-move-inner', to: { collectionId, parentId: null } });
        if (change === 'revoke') store.revoke(agent.credentialId);
        failed = true;
        if (stage === 'open') throw error;
        return { ...content, body: new ReadableStream({ start(controller) { controller.error(error); } }) };
      });
      try {
        if (change === 'none') await assert.rejects(pending, caught => caught === error);
        // Without access the whole search is refused, as it is before any file is read.
        else if (change === 'revoke') await assert.rejects(pending, caught => caught !== error && caught.code !== error.code);
        else assert.deepEqual(await pending, empty);
      } finally { release(); }
    });
});
