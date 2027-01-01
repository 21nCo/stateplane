import type { DriveNode, GrepResult, Parent } from '@stateplane/contracts';
import { TransportFailure } from '../errors.js';
import { measureText } from '../extraction.js';
import { driveScope, type DriveDeps } from './deps.js';
import { driveText } from './mutation.js';
import type { DriveTx } from './port.js';
import { createDriveRead } from './read.js';
import type { DriveServices } from './service.js';

const stopped = Symbol('grep budget exhausted');

function invalid(): never { throw new TransportFailure('INVALID_ARGUMENT'); }

class ScanTime {
  readonly signal: AbortSignal;
  #abort = new AbortController();
  #timer: ReturnType<typeof setTimeout>;
  #wallEnd: number;
  #work = 0;
  #stop = () => this.#abort.abort(stopped);

  constructor(private readonly deps: DriveDeps, readonly deadline: number) {
    const remaining = Math.max(0, deadline - deps.now());
    this.signal = this.#abort.signal;
    this.#wallEnd = performance.now() + remaining;
    this.#timer = setTimeout(this.#stop, Math.min(remaining, 2_147_483_647));
    deps.signal?.addEventListener('abort', this.#stop, { once: true });
    if (deps.signal?.aborted) this.#stop();
  }

  expired() {
    return this.signal.aborted || this.deps.now() >= this.deadline || performance.now() >= this.#wallEnd;
  }

  check() {
    if (this.expired()) {
      this.#stop();
      throw stopped;
    }
  }

  wait<T>(task: Promise<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const stop = () => reject(stopped);
      const cleanup = () => this.signal.removeEventListener('abort', stop);
      this.signal.addEventListener('abort', stop, { once: true });
      void task.then(value => { cleanup(); resolve(value); }, error => { cleanup(); reject(error); });
      if (this.signal.aborted) stop();
    });
  }

  work(units: number): Promise<void> | undefined {
    this.#work += units;
    if (this.#work < 131_072) return;
    this.#work = 0;
    // Workers' clocks can stay fixed during CPU work. Let the deadline timer run.
    return new Promise<void>(resolve => setTimeout(resolve, 0)).then(() => this.check());
  }

  close() {
    clearTimeout(this.#timer);
    this.deps.signal?.removeEventListener('abort', this.#stop);
  }
}

type FindLine = (line: string, first: boolean, last: boolean, time: ScanTime) => Promise<[number, number] | -1>;
type CharTest = (cp: number) => boolean;

function fold(cp: number) {
  return cp >= 65 && cp <= 90 ? cp + 32 : cp;
}

function literal(pattern: string, ignoreCase: boolean): FindLine {
  const needle = [...pattern].map(c => ignoreCase ? fold(c.codePointAt(0)!) : c.codePointAt(0)!);
  const prefix = new Uint32Array(needle.length);
  for (let i = 1, length = 0; i < needle.length; i++) {
    while (length && needle[length] !== needle[i]) length = prefix[length - 1];
    if (needle[length] === needle[i]) length++;
    prefix[i] = length;
  }
  return async (line, _first, _last, time) => {
    let matched = 0;
    for (let i = 0; i < line.length;) {
      const start = i;
      const end = i + 8192;
      for (; i < line.length && i < end;) {
        const cp = line.codePointAt(i)!;
        const value = ignoreCase ? fold(cp) : cp;
        i += cp > 0xffff ? 2 : 1;
        while (matched && needle[matched] !== value) matched = prefix[matched - 1];
        if (needle[matched] === value && ++matched === needle.length) return [i - pattern.length, i];
      }
      const pause = time.work(i - start);
      if (pause) await pause;
    }
    return -1;
  };
}

const punctuation = '\\.[]^$?*+()|{}-';
const classes: Record<string, CharTest> = {
  d: cp => cp >= 48 && cp <= 57,
  w: cp => cp === 95 || (cp >= 48 && cp <= 57) || (fold(cp) >= 97 && fold(cp) <= 122),
  s: cp => cp === 32 || (cp >= 9 && cp <= 13)
};

function regex(pattern: string, ignoreCase: boolean, multiline: boolean, limit: number): FindLine {
  const chars = [...pattern];
  let index = 0;
  const anchoredStart = chars[0] === '^';
  if (anchoredStart) index++;
  let anchoredEnd = false;
  const atoms: { test: CharTest; repeat: string }[] = [];

  function character(inClass: boolean): number | CharTest {
    const c = chars[index++] ?? invalid();
    if (c === '\\') {
      const escaped = chars[index++] ?? invalid();
      if (Object.hasOwn(classes, escaped)) return classes[escaped];
      if (escaped === 't') return 9;
      if (escaped === 'r') return 13;
      if (escaped === 'n' && inClass) return 10;
      if (!punctuation.includes(escaped)) invalid();
      return escaped.codePointAt(0)!;
    }
    if (c === '\r' || c === '\n' || (inClass ? '[-]'.includes(c) : '[]^$?*+()|{}'.includes(c))) invalid();
    return c.codePointAt(0)!;
  }

  function range(lo: number, hi: number): CharTest {
    if (lo > hi) invalid();
    return cp => (cp >= lo && cp <= hi) || (ignoreCase &&
      ((cp >= 65 && cp <= 90 && cp + 32 >= lo && cp + 32 <= hi) ||
       (cp >= 97 && cp <= 122 && cp - 32 >= lo && cp - 32 <= hi)));
  }

  function characterClass(): CharTest {
    index++;
    const negate = chars[index] === '^';
    if (negate) index++;
    const entries: CharTest[] = [];
    while (index < chars.length && chars[index] !== ']') {
      const start = character(true);
      if (chars[index] === '-') {
        index++;
        const end = character(true);
        if (typeof start !== 'number' || typeof end !== 'number') invalid();
        entries.push(range(start, end));
      } else entries.push(typeof start === 'number' ? range(start, start) : start);
    }
    if (!entries.length || chars[index++] !== ']') invalid();
    return cp => entries.some(test => test(cp)) !== negate;
  }

  while (index < chars.length) {
    if (chars[index] === '$' && index === chars.length - 1) {
      anchoredEnd = true;
      break;
    }
    let test: CharTest;
    if (chars[index] === '.') {
      index++;
      test = () => true;
    } else if (chars[index] === '[') {
      test = characterClass();
    } else {
      const value = character(false);
      test = typeof value === 'number' ? range(value, value) : value;
    }
    const repeat = chars[index] ?? '';
    if (repeat === '?' || repeat === '*' || repeat === '+') {
      atoms.push({ test, repeat });
      index++;
    } else atoms.push({ test, repeat: '' });
  }

  let current = new Int32Array(atoms.length + 1);
  let next = new Int32Array(atoms.length + 1);
  const merge = (states: Int32Array, i: number, start: number) => {
    if (states[i] < 0 || start < states[i]) states[i] = start;
  };

  return async (line, first, last, time) => {
    if (!multiline && ((anchoredStart && !first) || (anchoredEnd && !last))) return -1;
    current.fill(-1);
    let work = 0;
    let found: [number, number] | undefined;
    for (let offset = 0; ; ) {
      if (!found && (!anchoredStart || offset === 0)) merge(current, 0, offset);
      const end = offset === line.length;
      const cp = end ? -1 : line.codePointAt(offset)!;
      next.fill(-1);
      // At each offset keep one start per state. Epsilon edges only go forward.
      for (let i = 0; i < atoms.length; i++) {
        const start = current[i];
        if (start < 0 || (found && start !== found[0])) continue;
        const { test, repeat } = atoms[i];
        if (repeat === '?' || repeat === '*') merge(current, i + 1, start);
        if (!end && test(cp)) {
          if (repeat === '+' || repeat === '*') merge(next, i, start);
          if (repeat !== '*') merge(next, i + 1, start);
        }
      }
      const match = current[atoms.length];
      if (match >= 0 && (!anchoredEnd || end) && (!found || match === found[0])) found = [match, offset];
      // Extend the match while it can grow and still fit in an excerpt.
      if (end || (found && (offset - found[0] >= limit || !next.includes(found[0])))) return found ?? -1;
      const previous = current;
      current = next;
      next = previous;
      offset += cp > 0xffff ? 2 : 1;
      work += chars.length + 1;
      if (work >= 8192) {
        const pause = time.work(work);
        if (pause) await pause;
        work = 0;
      }
    }
  };
}

function excerpt(line: string, [start, end]: [number, number], limit: number) {
  function prefix(start: number) {
    let end = start;
    let remaining = limit;
    while (end < line.length) {
      const cp = line.codePointAt(end)!;
      remaining -= cp < 0x80 ? 1 : cp < 0x800 ? 2 : cp < 0x10000 ? 3 : 4;
      if (remaining < 0) break;
      end += cp > 0xffff ? 2 : 1;
    }
    return line.slice(start, end);
  }

  const beginning = prefix(0);
  if (end <= beginning.length && (start < beginning.length || start === line.length)) return beginning;
  if (start < line.length) return prefix(start);
  const bytes = new TextEncoder().encode(line.slice(-limit));
  let offset = Math.max(0, bytes.length - limit);
  while (offset < bytes.length && (bytes[offset] & 0xc0) === 0x80) offset++;
  return new TextDecoder('utf-8', { ignoreBOM: true }).decode(bytes.subarray(offset));
}

function isText(mimeType: string | null) {
  const type = mimeType?.split(';', 1)[0].trim().toLowerCase();
  return !!type && ((type.startsWith('text/') && type.length > 5) ||
    type === 'application/json' || type === 'application/xml');
}

async function readText(body: ReadableStream<Uint8Array>, size: number, time: ScanTime) {
  const bytes = new Uint8Array(size);
  const reader = body.getReader();
  let offset = 0;
  let ended = false;
  try {
    for (;;) {
      time.check();
      const chunk = await time.wait(reader.read());
      if (chunk.done) {
        ended = true;
        break;
      }
      if (chunk.value.byteLength > size - offset) throw new TransportFailure('DIGEST_MISMATCH');
      bytes.set(chunk.value, offset);
      offset += chunk.value.byteLength;
      const pause = time.work(256);
      if (pause) await pause;
    }
    if (offset !== size) throw new TransportFailure('DIGEST_MISMATCH');
    if (bytes.includes(0)) return null;
    try { return new TextDecoder('utf-8', { fatal: true }).decode(bytes); }
    catch (error) {
      if (error instanceof TypeError) return null;
      throw error;
    }
  } finally {
    if (!ended) void reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

function code(error: unknown) {
  return (error as { code?: string } | null)?.code;
}

export function createDriveGrep(deps: DriveDeps, read?: DriveServices['read']): DriveServices['grep'] {
  return async (credential, spaceId, input) => {
    const bounds = deps.grepBounds;
    if (!input || (input.mode !== 'literal' && input.mode !== 'regex') ||
      (input.ignoreCase !== undefined && typeof input.ignoreCase !== 'boolean') ||
      (input.multiline !== undefined && typeof input.multiline !== 'boolean')) invalid();
    const { pattern, mode, ignoreCase = false, multiline = false } = input;
    if (typeof pattern !== 'string' || pattern.length > bounds.patternBytes ||
      (measureText(pattern)?.bytes ?? Infinity) > bounds.patternBytes ||
      (mode === 'literal' && (!pattern || /[\r\n]/.test(pattern)))) invalid();
    const collectionId = driveText(input.collectionId);
    const parentId = input.parentId === null ? null : driveText(input.parentId);
    const access = [{ collectionId, capability: 'files:read' }] as const;
    const actor = Object.freeze({ ...credential });
    const request = driveScope(deps, actor, spaceId, access, 'read');
    const now = deps.now();
    const deadline = Math.min(request.deadline, now + bounds.timeoutMs);
    const reserve = Math.min(1_000, Math.ceil(Math.max(0, deadline - now) / 4));
    const validation = new ScanTime(deps, deadline);
    const time = new ScanTime(deps, deadline - reserve);
    const scope = { ...request, deadline: time.deadline, signal: time.signal };
    const open = read ?? createDriveRead({ ...deps, deadline: time.deadline, signal: time.signal }).read;
    const result: GrepResult = { matches: [], skipped: 0, complete: false };
    const skipped: string[] = [];
    const matched = new Map<(tx: DriveTx) => Promise<boolean>, GrepResult['matches']>();
    let count = 0;
    let files = 0;
    let bytes = 0;

    function transaction<T>(run: (tx: DriveTx) => Promise<T>) {
      time.check();
      return time.wait(deps.store.transaction(scope, run));
    }

    const folderPath = (ancestors: DriveNode[]) =>
      ancestors.length ? ancestors.map(node => node.name + '/').join('') : '';

    async function* walk(parent: Parent, prefix: string): AsyncGenerator<{ node: DriveNode; path: string }> {
      const deferred: DriveNode[] = [];
      let cursor: string | undefined;
      do {
        const page = await transaction(async tx => {
          if (parent.parentId !== null) {
            const ancestors = await tx.ancestors(parent);
            if ((parentId !== null && !ancestors.some(node => node.nodeId === parentId)) ||
              folderPath(ancestors) !== prefix) return null;
          }
          return tx.list(parent, false, cursor);
        }).catch(error => {
          if (code(error) === 'NOT_FOUND') throw stopped;
          throw error;
        });
        if (!page) throw stopped;
        const pause = time.work(256 * (1 + page.items.length));
        if (pause) await pause;
        for (const node of page.items) {
          time.check();
          while (deferred.length) {
            const folder = deferred[deferred.length - 1];
            // A folder's children sort at "name/". Siblings like "name.txt"
            // precede that prefix, including when they are on the next page.
            if (node.name.startsWith(folder.name) && node.name.charCodeAt(folder.name.length) < 47) break;
            deferred.pop();
            yield* walk({ collectionId, parentId: folder.nodeId }, prefix + folder.name + '/');
          }
          if (node.kind === 'folder') deferred.push(node);
          else yield { node, path: prefix + node.name };
        }
        cursor = page.nextCursor ?? undefined;
      } while (cursor !== undefined);
      for (const folder of deferred.reverse())
        yield* walk({ collectionId, parentId: folder.nodeId }, prefix + folder.name + '/');
    }

    /** The file while it is live, readable and inside the searched folder. */
    async function placed(tx: DriveTx, nodeId: string) {
      const fresh = await tx.node({ collectionId, nodeId });
      const ancestors = fresh ? await tx.ancestors(fresh) : [];
      return fresh && (parentId === null || ancestors.some(folder => folder.nodeId === parentId)) ? { fresh, ancestors } : null;
    }

    async function scan(node: DriveNode, path: string, find: FindLine) {
      const { nodeId, headVersion: version, mimeType, bytes: size } = node;
      if (node.state !== 'verified' || version === null || size === null ||
        size > bounds.fileBytes || !isText(mimeType)) {
        skipped.push(nodeId);
        return;
      }
      if (size > bounds.bytes - bytes) throw stopped;
      bytes += size;
      time.check();
      const pending = open(actor, spaceId, { collectionId, nodeId }, { version });
      let content;
      try {
        content = await time.wait(pending);
      } catch (error) {
        if (error === stopped) {
          void pending.then(late => late.body?.cancel(), () => {}).catch(() => {});
        }
        if (code(error) === 'NOT_FOUND') throw stopped;
        if (code(error) !== 'VERSION_PENDING' && code(error) !== 'VERSION_FAILED') throw error;
        skipped.push(nodeId);
        return;
      }
      if (content.revision !== node.revision || content.version !== version) {
        void content.body?.cancel().catch(() => {});
        throw stopped;
      }
      if (content.status !== 200 || !content.body || content.bytes !== size ||
        content.sha256 !== node.sha256 || content.mimeType !== mimeType) {
        void content.body?.cancel().catch(() => {});
        throw new TransportFailure('DIGEST_MISMATCH');
      }
      const text = await readText(content.body, size, time);
      time.check();
      // An ancestor can move without changing the file's own revision.
      const current = async (tx: DriveTx) => {
        const at = await placed(tx, nodeId);
        return !!at && at.fresh.revision === node.revision && at.fresh.headVersion === version &&
          folderPath(at.ancestors) + at.fresh.name === path;
      };
      if (!await transaction(current)) throw stopped;
      if (text === null) {
        skipped.push(nodeId);
        return;
      }
      const hits: GrepResult['matches'] = [];
      for (let start = 0, line = 1; start < text.length; line++) {
        const newline = text.indexOf('\n', start);
        const last = newline < 0 || newline === text.length - 1;
        const end = newline < 0 ? text.length : newline;
        const value = text.slice(start, newline >= 0 && text[end - 1] === '\r' ? end - 1 : end);
        const match = await find(value, line === 1, last, time);
        time.check();
        if (match !== -1) {
          hits.push({ collectionId, nodeId, path, line, version, excerpt: excerpt(value, match, bounds.excerptBytes) });
          matched.set(current, hits);
          if (++count >= bounds.matches) throw stopped;
        }
        if (last) break;
        start = end + 1;
        const pause = time.work(32);
        if (pause) await pause;
      }
    }

    const lostAccess = (error: unknown) => ['NOT_FOUND', 'FORBIDDEN', 'STALE_PLACEMENT'].includes(code(error) ?? '');
    try {
      const find = mode === 'regex' ? regex(pattern, ignoreCase, multiline, bounds.excerptBytes) : literal(pattern, ignoreCase);
      const parent = { collectionId, parentId };
      const parents = await transaction(async tx => {
        if (!await tx.root(collectionId)) throw new TransportFailure('NOT_FOUND');
        return tx.ancestors(parent);
      });
      const prefix = folderPath(parents);
      for await (const { node, path } of walk(parent, prefix)) {
        await scan(node, path, find).catch(async error => {
          // A read error can name the file. Give it out only while the file is still in the folder.
          if (error !== stopped && !await transaction(tx => placed(tx, node.nodeId))) throw stopped;
          throw error;
        });
        if (++files >= bounds.files || bytes >= bounds.bytes) throw stopped;
      }
      time.check();
      result.complete = true;
    } catch (error) {
      if (error !== stopped && !(matched.size && lostAccess(error)) &&
          !(['BACKPRESSURE', 'RATE_LIMITED'].includes(code(error) ?? '') && time.expired())) {
        validation.close();
        throw error;
      }
    } finally { time.close(); }
    try {
      if (!matched.size && !skipped.length) return result;
      validation.check();
      const confirmed = await validation.wait(deps.store.transaction({ ...request, deadline, signal: validation.signal }, async tx => {
        const matches: GrepResult['matches'] = [];
        for (const [current, hits] of matched) {
          validation.check();
          if (await current(tx)) matches.push(...hits);
        }
        let still = 0;
        for (const nodeId of skipped) {
          validation.check();
          if (await placed(tx, nodeId)) still++;
        }
        return { matches, skipped: still };
      }));
      validation.check();
      Object.assign(result, confirmed);
      result.complete &&= confirmed.matches.length === count && confirmed.skipped === skipped.length;
    } catch (error) {
      if (error !== stopped && !lostAccess(error) && !validation.expired()) throw error;
      result.complete = false;
    } finally { validation.close(); }
    return result;
  };
}
