import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { grepBounds } from '@stateplane/contracts';
import { createDriveDeps } from '../packages/application/dist/index.js';
import { memory, seed, setup } from './dgrep-scan.test.js';

test('grep hosts can lower every ceiling but cannot raise one', () => {
  const options = { store: memory('test-grep-ceilings'), blobs: {}, multipart: {} };
  for (const [key, max] of Object.entries(grepBounds)) {
    assert.equal(createDriveDeps({ ...options, grepBounds: { [key]: max - 1 } }).grepBounds[key], max - 1);
    assert.throws(() => createDriveDeps({ ...options, grepBounds: { [key]: max + 1 } }),
      { code: 'INVALID_ARGUMENT' }, key);
  }
});

const spaceId = 'test-grep-contract';
const store = memory(spaceId);
const text = 'é'.repeat(254) + ' 😀needle END';
const { scan } = setup(store, spaceId, await seed(store, spaceId, text));
const parentId = 'slow-folder';

test('grep excerpts include a literal or regex match crossing the byte boundary', { timeout: 5_000 }, async () => {
  for (const mode of ['literal', 'regex']) {
    const { matches: [match] } = await scan({ parentId, mode, pattern: ' 😀needle' }, { fileBytes: 1024 });
    assert.ok(match.excerpt.includes(' 😀needle'), mode);
    assert.ok(Buffer.byteLength(match.excerpt) <= 512);
    assert.ok(match.excerpt.isWellFormed());
  }
});

test('a regex excerpt contains the whole match and not only its first accepted character', { timeout: 5_000 }, async () => {
  const cases = [
    ['x'.repeat(510) + 'aaa', 'a+', 'aaa'],
    ['x'.repeat(510) + 'aaa' + 'x'.repeat(600) + 'aaaa', 'a+', 'aaa' + 'x'.repeat(509)],
    ['x'.repeat(510) + 'abbc', 'ab*c?', 'abbc'],
    ['x'.repeat(10) + 'a'.repeat(600), 'a+', 'a'.repeat(512)],
    ['x'.repeat(513) + 'aaa', 'a*', 'x'.repeat(512)],
    ['x'.repeat(510) + 'aaa', 'a+$', 'aaa']
  ];
  for (const [index, [line, pattern, excerpt]] of cases.entries()) {
    const spaceId = 'test-grep-whole-match-' + index;
    const store = memory(spaceId);
    const { scan } = setup(store, spaceId, await seed(store, spaceId, line));
    const { matches } = await scan({ parentId, mode: 'regex', pattern }, { fileBytes: 2048 });
    assert.deepEqual(matches.map(match => match.excerpt), [excerpt], pattern);
  }
});

test('a zero-width end match shows the end of a long line on character boundaries', { timeout: 5_000 }, async () => {
  const { matches: [match] } = await scan({ parentId, mode: 'regex', pattern: '$' }, { fileBytes: 1024 });
  assert.ok(match.excerpt.endsWith('😀needle END'));
  assert.ok(text.endsWith(match.excerpt));
  assert.ok(Buffer.byteLength(match.excerpt) <= 512);
  assert.ok(match.excerpt.isWellFormed());
});

test('grep rejects line breaks outside a regex character class', { timeout: 5_000 }, async () => {
  for (const [mode, pattern] of [['literal', 'a\nb'], ['literal', 'a\rb'], ['regex', 'a\nb'], ['regex', 'a\\nb']]) {
    await assert.rejects(scan({ mode, pattern }), { code: 'INVALID_ARGUMENT' }, JSON.stringify({ mode, pattern }));
  }
  const result = await scan({ parentId, mode: 'regex', pattern: '[^\\n]' }, { fileBytes: 1024 });
  assert.equal(result.matches.length, 1);
});

test('the grep contract and README document ASCII-only ignoreCase', { timeout: 5_000 }, async () => {
  for (const path of ['../packages/contracts/src/drive.ts', '../README.md']) {
    const source = await readFile(new URL(path, import.meta.url), 'utf8');
    assert.match(source, /ASCII letters A–Z only/, path);
  }
  for (const mode of ['literal', 'regex']) {
    const { matches } = await scan({ parentId, mode, pattern: 'É', ignoreCase: true }, { fileBytes: 1024 });
    assert.deepEqual(matches, []);
  }
});
