import test from 'node:test';
import assert from 'node:assert/strict';
import { driveName, drivePath } from '../packages/application/dist/index.js';

const invalid = { code: 'INVALID_ARGUMENT' };

test('Drive uses NFC and exactly the v1 edge whitespace set, retaining case and interior spaces', () => {
  const edges = '\t\n\v\f\r \u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006' +
    '\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000';
  for (const edge of edges) assert.equal(driveName(edge + 'E\u0301 A' + edge), 'É A');
  assert.equal(driveName('\ufeff x\u0085y\u200b'), '\ufeff x\u0085y\u200b');
  assert.notEqual(driveName('A'), driveName('a'));
  assert.throws(() => driveName(edges), invalid);
});

test('Drive rejects malformed text and unsafe decoded segments even after trimming', () => {
  for (const name of ['', ' . ', '..\u0085', '/', 'a/b', 'a\0b', '\ud800', '\udfff', '\ud800x']) {
    assert.throws(() => driveName(name), invalid);
    assert.throws(() => drivePath(['ok', name]), invalid);
  }
  assert.throws(() => drivePath(new Array(1)), invalid);
  assert.throws(() => driveName(null), invalid);
  assert.deepEqual(drivePath([' %2F ', 'e\u0301']), ['%2F', 'é']);
});

test('Drive bounds normalized UTF-8 bytes, including separators, and depth independently', () => {
  const name = '🪐'.repeat(63) + 'éx';
  assert.equal(driveName(' ' + name + ' '), name);
  assert.throws(() => driveName(name + 'x'), invalid);
  assert.deepEqual(drivePath([]), []);
  const deep = Array(64).fill('x');
  assert.deepEqual(drivePath(deep), deep);
  assert.throws(() => drivePath([...deep, 'x']), invalid);
  const exact = [...Array(15).fill(name), 'x'.repeat(254), 'x'];
  assert.deepEqual(drivePath(exact), exact);
  exact[16] = 'é';
  assert.throws(() => drivePath(exact), invalid);
});
