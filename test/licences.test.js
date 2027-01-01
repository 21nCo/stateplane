import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readdirSync, readFileSync } from 'node:fs';

const root = new URL('../', import.meta.url);
const text = path => readFileSync(new URL(path, root), 'utf8');

test('a package is MIT only if the README lists it, and every MIT package carries its licence', () => {
  const listed = text('README.md').split('### MIT packages')[1].split(/^#/m)[0];
  for (const name of readdirSync(new URL('packages/', root))) {
    if (!existsSync(new URL(`packages/${name}/package.json`, root))) continue;
    const mit = listed.includes('`packages/' + name + '`');
    assert.equal(JSON.parse(text(`packages/${name}/package.json`)).license, mit ? 'MIT' : 'AGPL-3.0-only', name);
    assert.equal(existsSync(new URL(`packages/${name}/LICENSE`, root)), mit, name);
  }
});
