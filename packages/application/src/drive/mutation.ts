import { sha256Hex } from '@stateplane/contracts';
import type { DriveNode, DriveReceipt, DriveRoot, StableErrorCode } from '@stateplane/contracts';
import { TransportFailure } from '../errors.js';
import { measureText } from '../extraction.js';
import type { Job } from '../host.js';
import type { DriveTx } from './port.js';
import type { DriveAccess, DriveIntent, DriveLock, DriveResult, DriveScope, LockTarget, NewDriveEvent, StoredVersion } from './types.js';

function fail(code: StableErrorCode): never { throw new TransportFailure(code); }

export function driveText(input: unknown, maxBytes = 512): string {
  if (typeof input !== 'string' || !input || input.length > maxBytes ||
    (measureText(input)?.bytes ?? Infinity) > maxBytes) fail('INVALID_ARGUMENT');
  return input;
}

// The engine orders keys the same way. Plain sort() differs for characters above U+FFFF.
const byUtf8 = (a: string, b: string) => Buffer.compare(Buffer.from(a), Buffer.from(b));

// Only data properties participate. Do not invoke accessors or JSON serialization hooks.
function canonical(value: unknown, depth: number): string {
  if (depth > 32) fail('INVALID_ARGUMENT');
  if (value === null || typeof value === 'boolean' || typeof value === 'string' ||
    (typeof value === 'number' && Number.isFinite(value))) return JSON.stringify(value);
  if (typeof value !== 'object') fail('INVALID_ARGUMENT');
  const field = (name: string) => {
    const d = Object.getOwnPropertyDescriptor(value, name);
    if (!d?.enumerable || !Object.hasOwn(d, 'value')) fail('INVALID_ARGUMENT');
    return canonical(d.value, depth + 1);
  };
  const keys = Reflect.ownKeys(value);
  if (Array.isArray(value)) {
    if (keys.length !== value.length + 1) fail('INVALID_ARGUMENT');
    return '[' + Array.from({ length: value.length }, (_, i) => field(String(i))).join(',') + ']';
  }
  const proto = Object.getPrototypeOf(value);
  if ((proto !== Object.prototype && proto !== null) || keys.some(k => typeof k !== 'string')) fail('INVALID_ARGUMENT');
  return '{' + (keys as string[]).sort(byUtf8).map(k => JSON.stringify(k) + ':' + field(k)).join(',') + '}';
}

export async function driveDigest(request: unknown): Promise<string> {
  return sha256Hex(canonical(request, 0));
}

export async function driveTokenDigest(token: string): Promise<string> {
  return sha256Hex(driveText(token, 1024));
}

export function driveAccess(intent: DriveIntent): DriveAccess[] {
  const { operation, sourceCollectionId, destinationCollectionId } = intent;
  if (!['create_root','rename_root','delete_root','restore_root','mkdir','create','write','rename',
    'delete','restore','move','copy','verify','fail'].includes(operation)) fail('INVALID_ARGUMENT');
  const transfer = operation === 'copy' || operation === 'move';
  if (transfer !== (destinationCollectionId !== null)) fail('INVALID_ARGUMENT');
  if (operation === 'create_root') return [];
  const access: DriveAccess[] = [{ collectionId: driveText(sourceCollectionId),
    capability: operation.endsWith('_root') ? 'files:admin' : operation === 'copy' ? 'files:read' : 'files:write' }];
  if (operation === 'move' && sourceCollectionId !== destinationCollectionId)
    access.push({ collectionId: sourceCollectionId, capability: 'files:read' });
  if (destinationCollectionId !== null)
    access.push({ collectionId: driveText(destinationCollectionId), capability: 'files:write' });
  return access;
}

export async function withDriveMutation(tx: DriveTx, command: DriveIntent,
  apply: () => Promise<DriveResult>): Promise<DriveReceipt> {
  const intent = Object.freeze({ ...command });
  driveText(intent.idempotencyKey, 256);
  driveText(intent.sourceCollectionId);
  if (typeof intent.requestDigest !== 'string' || !/^[0-9a-f]{64}$/.test(intent.requestDigest)) fail('INVALID_ARGUMENT');
  if (intent.operation === 'create_root' && !tx.scope.owner) fail('FORBIDDEN');
  await tx.require(driveAccess(intent));
  const replay = await tx.receipt(intent);
  if (replay) return disclosed(tx, intent, replay);
  if (tx.scope.readOnly || tx.scope.mode === 'read') fail('SPACE_UNAVAILABLE');
  const result = await apply();
  if (result.collectionId !== (intent.destinationCollectionId ?? intent.sourceCollectionId)) fail('CONFLICT');
  return disclosed(tx, intent, await tx.saveReceipt(intent, result));
}

/** These four need no right to read, so their receipt names the content only for a caller who has it.
 * It changes the view in place, because the store still sets the times in it. */
async function disclosed(tx: DriveTx, intent: DriveIntent, view: DriveReceipt): Promise<DriveReceipt> {
  if (['rename', 'delete', 'restore', 'move'].includes(intent.operation) &&
    !await tx.allows({ collectionId: intent.sourceCollectionId, capability: 'files:read' })) view.version = view.sha256 = null;
  return view;
}

export async function assertDriveLocks(tx: DriveTx, targets: readonly LockTarget[], token?: string): Promise<void> {
  const digest = token === undefined ? undefined : await driveTokenDigest(token);
  let matched = false;
  for (const target of targets) {
    const lock = await tx.lock(target);
    if (!lock) continue;
    if (lock.credentialId !== tx.scope.credential.credentialId || lock.tokenDigest !== digest ||
      !(Date.parse(lock.expiresAt) > await tx.now())) fail('LOCKED');
    matched = true;
  }
  if (digest !== undefined && !matched) fail('LOCKED');
}

// Only the transaction knows which collection grants were actually admitted.
const conflictHashes = new WeakMap<TransportFailure, Pick<DriveNode, 'collectionId' | 'sha256'> & {
  details: { currentRevision: number; currentSha256?: string | null };
}>();

export function assertDriveRevision(current: DriveNode | DriveRoot | null, expected: number | null): void {
  if (expected !== null && (!Number.isSafeInteger(expected) || expected < 1)) fail('INVALID_ARGUMENT');
  if ((current?.revision ?? null) === expected) return;
  const error = new TransportFailure('REVISION_CONFLICT');
  if (current) {
    const details = { currentRevision: current.revision };
    Object.assign(error, { details });
    if ('sha256' in current) conflictHashes.set(error, { collectionId: current.collectionId, sha256: current.sha256, details });
  }
  throw error;
}

export async function appendDriveHistory(tx: DriveTx, snapshot: DriveNode | DriveRoot, eventId: string): Promise<void> {
  const image = { ...snapshot };
  await tx.appendHistory({ snapshot: image, eventId, recordedAt: new Date(await tx.now()).toISOString() });
}

export async function appendDriveEvent(tx: DriveTx, event: NewDriveEvent): Promise<void> {
  driveText(event.eventId);
  if (!Number.isSafeInteger(event.revision) || event.revision < 1) fail('INVALID_ARGUMENT');
  await tx.appendEvent(event);
}

export function snapshotDriveScope(input: DriveScope): DriveScope {
  const { spaceId, deadline, mode, signal } = input;
  const credential = Object.freeze({ ...input.credential });
  driveText(spaceId);
  driveText(credential.credentialId);
  if (!Number.isSafeInteger(deadline) || !['read','write','replay'].includes(mode) ||
    !Array.isArray(input.access)) fail('INVALID_ARGUMENT');
  const access = Object.freeze(Array.from(input.access, (entry: DriveAccess) => {
    if (!entry) fail('INVALID_ARGUMENT');
    const { collectionId, capability } = entry;
    if (!['files:read','files:write','files:admin'].includes(capability)) fail('INVALID_ARGUMENT');
    return Object.freeze({ collectionId: driveText(collectionId), capability });
  }));
  return Object.freeze({ spaceId, deadline, mode, signal, credential, access });
}

type Method = Exclude<keyof DriveTx, 'scope'>;
/** Every method of the transaction, and whether it writes. A method missing here does not compile. */
const writes: Readonly<Record<Method, boolean>> = {
  now: false, require: false, recheck: false, allows: false, roots: false, root: false, assertRootNameFree: false,
  node: false, child: false, list: false, ancestors: false, subtree: false, checkPaths: false, nodeHistory: false,
  rootHistory: false, version: false, versions: false, receipt: false, feed: false, lock: false, scratch: false,
  opened: false, session: false, parts: false, blob: false, referenced: false, manifest: false,
  enqueue: true, saveRoot: true, saveNode: true, appendHistory: true, appendVersion: true, finishVersion: true,
  saveReceipt: true, appendEvent: true, acquire: true, bindLock: true, release: true, saveScratch: true,
  saveSession: true, savePart: true, saveBlob: true, saveManifest: true
};

type Image = DriveNode | DriveRoot;
const imageKey = (image: Image) => JSON.stringify([image.collectionId, 'nodeId' in image ? image.nodeId : null, image.revision]);
const receiptKey = (intent: DriveIntent) => JSON.stringify([intent.operation, intent.idempotencyKey]);

/** One ledger per callback, shared by the SQL and fixture adapters. Only completed calls count. */
function driveFacts() {
  const images = new Map<string, Image>();
  const history = new Map<string, { snapshot: Image; eventId: string }>();
  const events = new Map<string, NewDriveEvent>();
  const reserved = new Map<string, DriveIntent>();
  const results: DriveResult[] = [];
  const versions = new Set<string>();
  const finished = new Set<string>();
  const pending = new Set<string>();
  const jobs = new Set<string>();
  const vers = (node: { collectionId: string; nodeId: string }, version: number) =>
    JSON.stringify([node.collectionId, node.nodeId, version]);

  return {
    record(name: Method, args: unknown[], result: unknown) {
      const first = args[0];
      switch (name) {
        case 'saveRoot': case 'saveNode': {
          const image = first as Image;
          if (images.has(imageKey(image))) fail('CONFLICT');
          images.set(imageKey(image), image);
          break;
        }
        case 'appendHistory': {
          const h = first as { snapshot: Image; eventId: string };
          history.set(imageKey(h.snapshot), h);
          break;
        }
        case 'appendEvent': {
          const event = first as NewDriveEvent;
          events.set(event.eventId, event);
          break;
        }
        case 'receipt': {
          const intent = first as DriveIntent;
          if (!result) reserved.set(receiptKey(intent), intent);
          break;
        }
        case 'saveReceipt': {
          const intent = first as DriveIntent;
          const saved = reserved.get(receiptKey(intent));
          if (!saved || canonical(saved, 0) !== canonical(intent, 0)) fail('CONFLICT');
          reserved.delete(receiptKey(intent));
          results.push(args[1] as DriveResult);
          break;
        }
        case 'appendVersion': {
          const v = first as StoredVersion;
          versions.add(vers(v, v.version));
          if (v.state === 'pending') {
            if (!v.sessionId) fail('CONFLICT');
            pending.add(v.sessionId);
          }
          break;
        }
        case 'finishVersion':
          finished.add(vers(first as DriveNode, args[1] as number));
          break;
        case 'enqueue': {
          const job = first as Job;
          if (job.name !== 'drive.verify' || jobs.has(job.sessionId)) fail('CONFLICT');
          jobs.add(job.sessionId);
          break;
        }
      }
    },
    check() {
      if (reserved.size || images.size !== history.size || (images.size && !results.length) ||
        pending.size !== jobs.size || [...pending].some(id => !jobs.has(id))) fail('CONFLICT');
      const used = new Set<string>();
      for (const [key, image] of images) {
        const h = history.get(key);
        if (!h || canonical(h.snapshot, 0) !== canonical(image, 0) ||
          events.get(h.eventId)?.collectionId !== image.collectionId) fail('CONFLICT');
        used.add(h.eventId);
        if ('nodeId' in image && image.headVersion !== null) {
          versions.delete(vers(image, image.headVersion));
          finished.delete(vers(image, image.headVersion));
        }
      }
      if (versions.size || finished.size || used.size !== events.size) fail('CONFLICT');
      for (const event of events.values()) {
        const key = JSON.stringify([event.collectionId, event.nodeId, event.revision]);
        if (history.get(key)?.eventId !== event.eventId) fail('CONFLICT');
      }
      for (const result of results) {
        const key = JSON.stringify([result.collectionId, result.nodeId, result.revision]);
        const image = images.get(key);
        if (!image || (result.version !== null && (!('headVersion' in image) || result.version !== image.headVersion)) ||
          (result.sha256 !== null && (!('sha256' in image) || result.sha256 !== image.sha256))) fail('CONFLICT');
      }
    }
  };
}

export async function runDriveTransaction<T>(raw: DriveTx, run: (tx: DriveTx) => Promise<T>,
  finalize: () => Promise<void>): Promise<T> {
  const facts = driveFacts();
  const pending = new Set<Promise<void>>();
  const grants = [...raw.scope.access];
  const created = new Set<string>();
  let lockExpiry = Infinity;
  let sealed = false;
  let failure: { error: unknown } | undefined;

  function guard(name: Method, [first, second]: unknown[]) {
    const { mode, readOnly, owner } = raw.scope;
    if (writes[name] && (mode === 'read' || readOnly)) fail('SPACE_UNAVAILABLE');
    if (name === 'roots' || name === 'now' || name === 'require' || name === 'recheck' || name === 'allows') return;
    if (name === 'receipt' || name === 'saveReceipt') {
      const intent = first as DriveIntent;
      if (intent.operation === 'create_root' && !owner) fail('FORBIDDEN');
      for (const access of driveAccess(intent))
        if (!grants.some(g => g.collectionId === access.collectionId && g.capability === access.capability)) fail('FORBIDDEN');
      return;
    }
    if (name === 'enqueue' && (first as Job).name !== 'drive.verify') fail('FORBIDDEN');
    if (name === 'bindLock' && (first as LockTarget).collectionId !== (second as LockTarget).collectionId)
      fail('FORBIDDEN');
    if (name === 'assertRootNameFree' && owner) return;
    if (name === 'saveRoot' && owner && second === null) return;
    const ref = first as { collectionId?: string; snapshot?: Image; target?: LockTarget };
    let id: string | undefined;
    switch (name) {
      case 'root': case 'rootHistory': case 'feed': id = first as string; break;
      case 'appendHistory': id = ref.snapshot?.collectionId; break;
      case 'acquire': id = ref.target?.collectionId; break;
      case 'opened': case 'session': case 'parts': case 'savePart': case 'enqueue':
      case 'blob': case 'manifest': case 'referenced': case 'saveBlob': case 'saveManifest':
      case 'assertRootNameFree': break;
      default: id = ref.collectionId;
    }
    if (id && created.has(id) && (name === 'appendHistory' || name === 'appendEvent' || name === 'root')) return;
    const allowed = grants.filter(g => id === undefined || g.collectionId === id);
    if (!allowed.length) fail('FORBIDDEN');
    if (name === 'saveRoot' || name === 'assertRootNameFree' || name === 'rootHistory') {
      if (!allowed.some(g => g.capability === 'files:admin' || (name === 'assertRootNameFree' && g.capability === 'files:write')))
        fail('FORBIDDEN');
    } else if (name === 'feed' || name === 'versions' || name === 'list' || name === 'nodeHistory' || name === 'scratch') {
      if (!allowed.some(g => g.capability === 'files:read')) fail('FORBIDDEN');
    } else if (writes[name] || ['session','parts','opened'].includes(name)) {
      const admin = (name === 'appendEvent' && (first as NewDriveEvent).nodeId === null) ||
        (name === 'appendHistory' && ref.snapshot && !('nodeId' in ref.snapshot));
      if (!allowed.some(g => g.capability === (admin ? 'files:admin' : 'files:write'))) fail('FORBIDDEN');
    } else if (name !== 'root' && name !== 'checkPaths' && !allowed.some(g => g.capability !== 'files:admin')) {
      fail('FORBIDDEN');
    }
  }

  // Capture a guarded method even when destructured. A swallowed rejection poisons the transaction.
  const tx = { scope: raw.scope } as DriveTx;
  for (const name of Object.keys(writes) as Method[]) {
    const call = raw[name];
    const guarded = (...input: unknown[]) => {
      if (sealed) return Promise.reject(new TransportFailure('CONFLICT'));
      const task = (async () => {
        const args = structuredClone(input);
        guard(name, args);
        const result = await Reflect.apply(call as (...values: unknown[]) => Promise<unknown>, raw, args);
        facts.record(name, args, result);
        if (name === 'require') grants.push(...args[0] as DriveAccess[]);
        if ((name === 'lock' && result) || name === 'acquire') {
          const lock = (name === 'acquire' ? args[0] : result) as DriveLock;
          lockExpiry = Math.min(lockExpiry, Date.parse(lock.expiresAt));
        }
        if (name === 'saveRoot' && args[1] === null) created.add((args[0] as DriveRoot).collectionId);
        return name === 'saveReceipt' || name === 'receipt' ? result : structuredClone(result);
      })();
      const done = task.then(() => {}, error => { failure ??= { error }; });
      pending.add(done);
      void done.then(() => pending.delete(done));
      return task;
    };
    Object.defineProperty(tx, name, { value: guarded, enumerable: true });
  }
  Object.freeze(tx);
  let result: T;
  try {
    try { result = await run(tx); }
    finally {
      sealed = true;
      await Promise.all(pending);
    }
  } catch (error) {
    const conflict = error instanceof TransportFailure && conflictHashes.get(error);
    if (conflict) {
      const { collectionId } = conflict;
      if (!grants.some(g => g.collectionId === collectionId && g.capability === 'files:read')) {
        if (!raw.scope.owner) throw error;
        await raw.require([{ collectionId, capability: 'files:read' }]);
      }
      await raw.recheck();
      conflict.details.currentSha256 = conflict.sha256;
    }
    throw error;
  }
  if (failure) throw failure.error;
  facts.check();
  await finalize();
  const detached = structuredClone(result);
  await raw.recheck();
  if (lockExpiry !== Infinity && !(lockExpiry > await raw.now())) fail('LOCKED');
  return detached;
}
