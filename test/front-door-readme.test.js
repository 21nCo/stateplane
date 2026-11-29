import { test } from 'node:test';
import { strict as assert } from 'node:assert';
import { readFile } from 'node:fs/promises';

// The stateplane package's README is Stateplane's full README on npm. Its command section is the CLI README's, word
// for word, and names every command the CLI accepts.
const root = new URL('../', import.meta.url);
const read = async path => (await readFile(new URL(path, root), 'utf8')).replace(/\r\n/g, '\n');
const region = (text, name) => {
  const match = new RegExp(`<!-- region:${name} -->\\n([\\s\\S]*?)<!-- endregion:${name} -->`).exec(text);
  assert(match, `missing region ${name}`);
  return match[1];
};

test('the stateplane README is the full product README, in step with the CLI README', async () => {
  const bare = await read('packages/stateplane/README.md');
  const cli = await read('packages/cli/README.md');
  const commands = region(bare, 'commands');
  assert.equal(commands, region(cli, 'commands'), 'the command sections of the two READMEs must match');

  const source = await read('packages/cli/src/run.ts');
  const accepted = new Set([...source.matchAll(/'([a-z]+) ([a-z-]+)'\s*:/g)].map(match => `${match[1]} ${match[2]}`));
  assert(accepted.size > 40, 'expected the CLI command tables');
  const rows = new Map([...commands.matchAll(/^\| `([a-z]+)` \| (.+) \|$/gm)].map(match => [match[1], match[2]]));
  for (const command of accepted) {
    const [group, action] = command.split(' ');
    const listed = [...(rows.get(group) ?? '').matchAll(/`([a-z-]+)/g)].map(match => match[1]);
    assert(listed.includes(action), `the README command table must list ${command}`);
  }

  const code = [...bare.matchAll(/```[a-z]*\n([\s\S]*?)```/g)].map(match => match[1]).join('\n');
  assert.match(code, /\bnpm install (?:--global )?stateplane\b/);
  assert.match(code, /\bnpx stateplane\b/);
  const sections = [...bare.matchAll(/^## (.+)$/gm)].map(match => match[1]);
  assert(sections.indexOf('Packages') >= sections.length - 2, 'scoped packages belong in a "## Packages" section near the end');
});
