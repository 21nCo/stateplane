import { test } from 'node:test';
import { strict as assert } from 'node:assert';
import { readFile } from 'node:fs/promises';
import { npmTagForVersion } from '../scripts/release-version.mjs';

const root = new URL('../', import.meta.url);
const readJson = async path => JSON.parse(await readFile(new URL(path, root), 'utf8'));

test('every release target has a publish tag trigger and a matching public package', async () => {
  const targets = await readJson('release-packages.json');
  const workflow = await readFile(new URL('.github/workflows/publish-tag.yml', root), 'utf8');
  const triggers = [...workflow.matchAll(/^\s+- '([a-z0-9-]+)-v\*\.\*\.\*'$/gm)].map(match => match[1]);
  const slugs = targets.map(target => target.slug);
  assert.equal(new Set(slugs).size, slugs.length, 'release target slugs must be unique');
  assert.equal(new Set(triggers).size, triggers.length, 'publish tag triggers must be unique');
  assert.deepEqual([...triggers].sort(), [...slugs].sort());
  for (const target of targets) {
    const manifest = await readJson(`${target.path}/package.json`);
    assert.equal(manifest.name, target.name, `${target.path} must publish as ${target.name}`);
    assert(!manifest.private, `${target.name} must not be private`);
    assert.equal(manifest.repository?.directory, target.path, `${target.name} repository.directory must be ${target.path}`);
  }
});

test('stateplane and @stateplane/cli release together at one version', async () => {
  const cli = await readJson('packages/cli/package.json');
  const bare = await readJson('packages/stateplane/package.json');
  assert.equal(bare.version, cli.version);
  // pnpm packs workspace:* as the exact version, so stateplane runs the CLI released with it.
  assert.deepEqual(bare.dependencies, { '@stateplane/cli': 'workspace:*' });
  assert.deepEqual(bare.bin, { stateplane: './bin/stateplane.js' });
  assert.deepEqual(cli.bin, { stateplane: './bin/stateplane.js' });
  assert.equal(bare.exports, undefined, 'stateplane is a bin only: scripts import @stateplane/cli');
  assert.deepEqual(Object.keys(cli.dependencies ?? {}), [], '@stateplane/cli bundles everything it runs');
});

test('only prerelease identifiers select the npm next tag', () => {
  assert.equal(npmTagForVersion('0.1.0'), 'latest');
  assert.equal(npmTagForVersion('0.1.0+build-5'), 'latest');
  assert.equal(npmTagForVersion('0.1.0-rc.1'), 'next');
  assert.equal(npmTagForVersion('0.1.0-rc.1+build-5'), 'next');
});

test('a release tag resolves only to the exact package version, without build metadata', async () => {
  const { spawnSync } = await import('node:child_process');
  const { version } = await readJson('packages/stateplane/package.json');
  const resolveTag = tag => spawnSync(process.execPath, ['scripts/resolve-release-tag.mjs', tag],
    { cwd: new URL('.', root), encoding: 'utf8', env: { ...process.env, GITHUB_OUTPUT: '' } });
  const resolved = resolveTag(`stateplane-v${version}`);
  assert.equal(resolved.status, 0, resolved.stderr);
  assert.deepEqual(JSON.parse(resolved.stdout).name, 'stateplane');
  assert.equal(JSON.parse(resolveTag(`stateplane-cli-v${version}`).stdout).path, 'packages/cli');
  // pnpm pack drops build metadata, so the published version would not be the tag's.
  assert.notEqual(resolveTag(`stateplane-v${version}+build.5`).status, 0);
  assert.notEqual(resolveTag('stateplane-v9.9.9').status, 0);
  assert.notEqual(resolveTag(`unknown-v${version}`).status, 0);
});
