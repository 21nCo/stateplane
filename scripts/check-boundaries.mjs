import { readFile, readdir } from 'node:fs/promises';
import { createRequire } from 'node:module';
import pathModule, { join, relative, resolve, win32 } from 'node:path';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';

const root = resolve(import.meta.dirname, '..');
const requireFromApp = createRequire(join(root, 'app/package.json'));
const { parse: parseSvelte } = requireFromApp('svelte/compiler');
const roles = new Map([
  ['contracts', []], ['engine', ['contracts']], ['application', ['contracts']],
  ['postgres', ['contracts', 'application', 'retrieval']],
  ['auth', ['contracts']], ['storage', ['application', 'contracts']], ['retrieval', ['contracts']],
  ['workers', ['application', 'contracts']], ['api', ['application', 'auth', 'contracts']],
  ['mcp', ['application', 'auth', 'contracts']], ['cli', ['contracts']], ['testing', ['contracts', 'engine', 'application']],
  ['read-model', []],
  // The npm package `stateplane`: a bin that runs the published CLI at its own version.
  ['stateplane', ['cli']]
]);
const closedPackages = new Set(['engine']);
const postgresDriver = /^(?:pg|postgres|@types\/pg)(?:\/|$)/;

/** List source files recursively for the workspace boundary scan. */
async function walk(dir) {
  const result = [];
  for (const entry of await readdir(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) result.push(...await walk(path));
    else if (/\.(?:ts|js|svelte)$/.test(entry.name)) result.push(path);
  }
  return result;
}

/** Read a statically known module specifier from a Svelte expression. */
function markupSpecifier(value) {
  if (typeof value?.value === 'string') return value.value;
  if (value?.type === 'TemplateLiteral' && value.expressions.length === 0 && value.quasis.length === 1) {
    return value.quasis[0].value.cooked;
  }
  return null;
}

/** Traverse Svelte markup expressions once and collect literal module loads. */
function visitMarkup(value, result, seen) {
  if (!value || typeof value !== 'object' || seen.has(value)) return;
  seen.add(value);
  if (value.type === 'ImportExpression') {
    const specifier = markupSpecifier(value.source);
    if (specifier !== null) result.push(specifier);
  }
  if (value.type === 'CallExpression' && value.callee?.name === 'require') {
    const specifier = markupSpecifier(value.arguments?.[0]);
    if (specifier !== null) result.push(specifier);
  }
  for (const child of Object.values(value)) {
    if (Array.isArray(child)) child.forEach(item => visitMarkup(item, result, seen));
    else visitMarkup(child, result, seen);
  }
}

/** Collect module loads in Svelte markup, including event expressions. */
function markupSpecifiers(fragment) {
  const result = [];
  visitMarkup(fragment, result, new Set());
  return result;
}

/** Read a string or no-substitution template module specifier from TypeScript. */
function typeScriptSpecifier(value) {
  return value && (ts.isStringLiteral(value) || ts.isNoSubstitutionTemplateLiteral(value)) ? value.text : null;
}

/** Traverse one TypeScript AST for static and literal runtime dependencies. */
function visitTypeScript(node, result) {
  let specifier = null;
  if (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) {
    specifier = typeScriptSpecifier(node.moduleSpecifier);
  } else if (ts.isExternalModuleReference(node)) {
    specifier = typeScriptSpecifier(node.expression);
  } else if (ts.isCallExpression(node) && node.arguments.length > 0 &&
    (node.expression.kind === ts.SyntaxKind.ImportKeyword || ts.isIdentifier(node.expression) && node.expression.text === 'require')) {
    specifier = typeScriptSpecifier(node.arguments[0]);
  } else if (ts.isImportTypeNode(node) && ts.isLiteralTypeNode(node.argument)) {
    specifier = typeScriptSpecifier(node.argument.literal);
  }
  if (specifier !== null) result.push(specifier);
  ts.forEachChild(node, child => visitTypeScript(child, result));
}

/** Extract literal dependency specifiers from TypeScript and Svelte scripts and markup. */
export function moduleSpecifiers(path, source) {
  const result = [];
  const svelte = path.endsWith('.svelte') ? parseSvelte(source, { modern: true, filename: path }) : null;
  const segments = svelte ? [svelte.module, svelte.instance].filter(Boolean).map(script => source.slice(script.content.start, script.content.end)) : [source];
  for (const script of segments) {
    const ast = ts.createSourceFile(path.endsWith('.svelte') ? `${path}.ts` : path, script, ts.ScriptTarget.Latest, true);
    if (ast.parseDiagnostics.length) throw new Error(`${path}: invalid script syntax`);
    visitTypeScript(ast, result);
  }
  if (svelte) result.push(...markupSpecifiers(svelte.fragment));
  return result;
}

/** SvelteKit server entrypoints and private server modules stay outside browser policy. */
export function isBrowserSource(rel) {
  rel = rel.replaceAll('\\', '/');
  if (!rel.startsWith('app/src/')) return false;
  const name = rel.split('/').at(-1);
  if (/\.server\.[cm]?[jt]s$/.test(name) || /^\+server\.[cm]?[jt]s$/.test(name)) return false;
  return !rel.startsWith('app/src/lib/server/');
}

/** Classify a source using the path rules of its host, then normalize separators. */
function sourceLocation(path, base) {
  const paths = /^(?:[a-z]:[\\/]|\\\\)/i.test(path) ? win32 : pathModule;
  const rel = paths.relative(base, path).replaceAll('\\', '/');
  return { paths, rel, role: rel.startsWith('packages/') ? rel.split('/')[1] : null, browser: isBrowserSource(rel) };
}

/** Apply the dependency graph and server import policy to one specifier. */
function specifierProblems(rel, role, browser, specifier, local) {
  const problems = [];
  const target = specifier.match(/^@stateplane\/([^/]+)/)?.[1] ?? local.match(/^packages\/([^/]+)/)?.[1];
  if (closedPackages.has(role)) {
    const internal = local.startsWith(`packages/${role}/`);
    const allowed = roles.get(role).some(name => specifier === `@stateplane/${name}`);
    if (!internal && !allowed) problems.push(`${rel}: forbidden dependency ${specifier}`);
  } else if (role && target && target !== role && !roles.get(role)?.includes(target)) {
    problems.push(`${rel}: forbidden dependency ${specifier}`);
  }
  if (browser && target && target !== 'contracts') problems.push(`${rel}: browser imports ${specifier}`);
  if (role === 'application' && postgresDriver.test(specifier)) problems.push(`${rel}: forbidden dependency ${specifier}`);
  const serverLocal = /^app\/src\/lib\/server(?:\/|$)/.test(local) || /\.server(?:\.|$)/.test(local) || /\/\+server(?:\.|$)/.test(local);
  if (browser && (/^(?:node:|pg$|@authfn\/|@mcpfn\/|@superfunctions\/|@datafn\/|\$env\/(?:static|dynamic)\/private|\$lib\/server(?:\/|$))/.test(specifier) || serverLocal)) {
    problems.push(`${rel}: browser imports server package ${specifier}`);
  }
  if (role === 'contracts' && /^(?:node:|pg$|@authfn\/|@mcpfn\/|@superfunctions\/|@datafn\/)/.test(specifier)) problems.push(`${rel}: contracts import runtime ${specifier}`);
  return problems;
}

/** Apply package and browser dependency rules to one source file. */
export function sourceProblems(path, source, base = root) {
  const problems = [];
  const { paths, rel, role, browser } = sourceLocation(path, base);
  if (role && !roles.has(role)) problems.push(`${rel}: unknown package role ${role}`);
  for (const specifier of moduleSpecifiers(path, source)) {
    const local = specifier.startsWith('.') ? paths.relative(base, paths.resolve(paths.dirname(path), specifier)).replaceAll('\\', '/') : '';
    problems.push(...specifierProblems(rel, role, browser, specifier, local));
  }
  return problems;
}

/** Check package declarations and every package and app source in a workspace. */
export async function checkBoundaries(base = root) {
  const problems = [];
  const packageNames = await readdir(join(base, 'packages'), { withFileTypes: true });
  for (const entry of packageNames.filter(item => item.isDirectory())) {
    const role = entry.name;
    if (!roles.has(role)) { problems.push(`packages/${role}: unknown package role`); continue; }
    const pkg = JSON.parse(await readFile(join(base, 'packages', role, 'package.json'), 'utf8'));
    const runtime = Object.keys(pkg.dependencies ?? {}).filter(name => name.startsWith('@stateplane/'));
    // The distributable CLI compiles against contracts but bundles its only
    // workspace dependency, so npm consumers must not resolve it at runtime.
    if (role === 'cli' && runtime.length > 0)
      problems.push('cli: private workspace dependency in distributable runtime');
    const names = role === 'cli' ? [...runtime,...Object.keys(pkg.devDependencies ?? {})] : runtime;
    const declared = names.filter(name => name.startsWith('@stateplane/')).map(name => name.split('/')[1]);
    const allowed = roles.get(role);
    if (closedPackages.has(role) || role === 'application') {
      for (const group of ['dependencies', 'optionalDependencies', 'peerDependencies', 'devDependencies']) {
        for (const name of Object.keys(pkg[group] ?? {})) {
          if ((closedPackages.has(role) || name.startsWith('@stateplane/') || postgresDriver.test(name)) &&
            !allowed.some(target => name === `@stateplane/${target}`)) {
            problems.push(`${role}: forbidden dependency ${name} in ${group}`);
          }
        }
      }
    }
    if (declared.length !== allowed.length || declared.some(name => !allowed.includes(name))) {
      problems.push(`${role}: dependency declaration differs from allowed graph`);
    }
  }
  const files = [...await walk(join(base, 'packages')), ...await walk(join(base, 'app/src'))];
  for (const path of files) {
    try { problems.push(...sourceProblems(path, await readFile(path, 'utf8'), base)); }
    catch (error) { problems.push(`${relative(base, path)}: ${error.message}`); }
  }
  return problems;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const problems = await checkBoundaries();
  if (problems.length) { console.error(problems.join('\n')); process.exitCode = 1; }
  else console.log('Package and browser boundaries pass');
}
