import { driveBounds } from '@stateplane/contracts';
import type { DriveNode, DriveReceipt, DriveRoot, NodeRef, Parent, StableErrorCode, UploadState } from '@stateplane/contracts';
import {
  assertDriveRevision, driveAccess, driveName, drivePath, runDriveTransaction, snapshotDriveScope, TransportFailure
} from '@stateplane/application';
import type {
  ChunkManifest, DriveAccess, DriveAdmission, DriveBlob, DriveCursorPage, DriveCursors, DriveHistory, DriveIntent,
  DriveLock, DriveStore, DriveTx, FeedEntry, Job, LockTarget, NamedChild, ScratchEntry, StoredPart, StoredVersion,
  UploadSession
} from '@stateplane/application';

export interface MemoryDriveAgent {
  credentialId: string; principalId: string; access: DriveAccess[]; expiresAt?: number;
}
export interface MemoryDriveOptions {
  spaceId: string; ownerId: string; now?: () => number;
  roots?: DriveRoot[]; agents?: MemoryDriveAgent[];
  placementGeneration?: number; policyVersion?: number; readOnly?: boolean;
  receiptTtlMs?: number; pins?: string[];
}
export interface MemoryDriveStore extends DriveStore, DriveCursors {
  jobs(): Job[];
  revoke(credentialId: string): void;
  setReadOnly(value: boolean): void;
  setPlacement(generation: number): void;
}

function fail(code: StableErrorCode, details?: unknown): never {
  throw Object.assign(new TransportFailure(code), details ? { details } : {});
}
const key = (...parts: unknown[]) => JSON.stringify(parts);
const byBytes = (a: string, b: string) => Buffer.compare(Buffer.from(a), Buffer.from(b));
const nodeKey = (n: NodeRef) => key(n.collectionId, n.nodeId);
const versionKey = (n: NodeRef, version: number) => key(n.collectionId, n.nodeId, version);
const targetKey = (t: LockTarget) => 'nodeId' in t ? nodeKey(t) : key(t.collectionId, t.parentId, driveName(t.nameKey));
const same = (a: NodeRef, b: NodeRef) => nodeKey(a) === nodeKey(b);
const iso = (ms: number) => new Date(ms).toISOString();
const positive = (n: number) => Number.isSafeInteger(n) && n > 0;

function initialState(options: MemoryDriveOptions) {
  return {
    roots: new Map((options.roots ?? []).map(root => [root.collectionId, root])),
    nodes: new Map<string, DriveNode>(), versions: new Map<string, StoredVersion>(),
    nodeHistory: new Map<string, DriveHistory<DriveNode>>(), rootHistory: new Map<string, DriveHistory<DriveRoot>>(),
    receipts: new Map<string, { intent: DriveIntent; receipt: DriveReceipt }>(),
    feed: [] as FeedEntry[], jobs: [] as Job[], serial: 0,
    locks: new Map<string, DriveLock>(), scratch: new Map<string, ScratchEntry>(),
    sessions: new Map<string, UploadSession>(), parts: new Map<string, StoredPart>(),
    attemptExpiry: new Map<string, number>(),
    blobs: new Map<string, DriveBlob>(), manifests: new Map<string, ChunkManifest>(),
    pins: new Set(options.pins)
  };
}
type State = ReturnType<typeof initialState>;

function memoryCursors(now: () => number): DriveCursors {
  const issued = new Map<string, { binding: string; after: string; expires: number }>();
  const binding = (s: DriveAdmission, p: DriveCursorPage) => key(s.spaceId, s.credential.credentialId,
    s.principalId, s.policyVersion, s.placementGeneration, p);
  return {
    seal(scope, page, after) {
      const cursor = crypto.randomUUID();
      issued.set(cursor, { binding: binding(scope, page), after, expires: now() + 86_400_000 });
      return cursor;
    },
    open(scope, page, cursor) {
      const entry = issued.get(cursor);
      if (!entry || entry.binding !== binding(scope, page) || entry.expires <= now()) fail('CURSOR_INVALID');
      return entry.after;
    }
  };
}

/** A serialized copy-on-write fixture. Policy changes stay outside the snapshot so a
 * mid-callback revocation can invalidate even a transaction that has finished its writes. */
export function createMemoryDriveStore(options: MemoryDriveOptions): MemoryDriveStore {
  const { spaceId, ownerId, now = Date.now, receiptTtlMs = 86_400_000 } = options;
  let { readOnly = false, policyVersion = 1, placementGeneration = 1 } = options;
  const agents = new Map(structuredClone(options.agents ?? []).map(a => [a.credentialId, a]));
  const revoked = new Set<string>();
  const cursors = memoryCursors(now);
  let state = structuredClone(initialState(options));
  let tail = Promise.resolve();
  async function exclusive<T>(work: () => Promise<T>) {
    const previous = tail;
    let release!: () => void;
    tail = new Promise<void>(resolve => { release = resolve; });
    await previous;
    try { return await work(); } finally { release(); }
  }
  async function commit<T>(scope: DriveAdmission, check: () => void, agent: MemoryDriveAgent | undefined,
    run: (tx: DriveTx) => Promise<T>) {
    check();
    const draft = structuredClone(state);
    const { tx, finalize } = memoryTx(draft, scope, check, agent, now, cursors, receiptTtlMs);
    await tx.require(scope.access);
    const result = await runDriveTransaction(tx, run, finalize);
    check();
    state = draft;
    return result;
  }
  return {
    ...cursors,
    jobs: () => structuredClone(state.jobs),
    revoke(id) { revoked.add(id); policyVersion++; },
    setReadOnly(value) { readOnly = value; policyVersion++; },
    setPlacement(generation) { placementGeneration = generation; },
    async expireUploads(limit, deadline) {
      if (!positive(limit) || limit > 100 || !positive(deadline)) fail('INVALID_ARGUMENT');
      return exclusive(async () => {
        const time = now();
        if (time >= deadline) fail('BACKPRESSURE');
        const running = (s: UploadSession) => transitions[s.state].includes('expired');
        return [...state.sessions.values()].filter(s => s.cleanedAt === null && s.state !== 'pending' &&
          s.placementGeneration === placementGeneration &&
          (running(s) ? Date.parse(s.expiresAt) <= time : Date.parse(s.updatedAt) <= time - 60_000))
          .sort((a, b) => byBytes(a.updatedAt, b.updatedAt) || byBytes(a.sessionId, b.sessionId))
          .slice(0, limit).map(s => {
            if (running(s)) s.state = 'expired';
            s.updatedAt = iso(time);
            const fence = ++s.fence;
            return { stagingKey: s.stagingKey, providerUploadId: s.providerUploadId,
              cleaned: () => exclusive(async () => {
                if (now() >= deadline) fail('BACKPRESSURE');
                const row = state.sessions.get(s.sessionId);
                if (row?.fence === fence) row.cleanedAt = iso(now());
              }) };
          });
      });
    },
    async stalledUploads(pendingMs, after, limit, deadline) {
      if (!positive(pendingMs) || !positive(limit) || limit > 100 || !positive(deadline)) fail('INVALID_ARGUMENT');
      return exclusive(async () => {
        const time = now();
        if (time >= deadline) fail('BACKPRESSURE');
        return [...state.sessions.values()].filter(s => s.state === 'pending' && byBytes(s.sessionId, after) > 0 &&
          Date.parse(s.updatedAt) <= time - pendingMs)
          .sort((a, b) => byBytes(a.sessionId, b.sessionId)).slice(0, limit)
          .map(({ sessionId, collectionId, credentialId, principalId, placementGeneration }) => ({
            sessionId,
            transaction: run => exclusive(() => {
              const owner = principalId === ownerId;
              const access: DriveAccess[] = [{ collectionId, capability: 'files:write' }];
              const scope: DriveAdmission = Object.freeze({ credential: owner
                ? { kind: 'session', credentialId, userPrincipalId: principalId } : { kind: 'api-key', credentialId },
                spaceId, access, mode: 'write', deadline, principalId, owner, placementGeneration, policyVersion, readOnly });
              return commit(scope, () => {
                if (now() >= deadline) fail('BACKPRESSURE');
                if (readOnly) fail('SPACE_UNAVAILABLE');
              }, { credentialId, principalId, access }, run);
            })
          }));
      });
    },
    async transaction(input, run) {
      const fixed = snapshotDriveScope(input);
      return exclusive(async () => {
        const { credential, mode } = fixed;
        const agent = credential.kind === 'api-key' ? agents.get(credential.credentialId) : undefined;
        const owner = credential.kind === 'session' && credential.userPrincipalId === ownerId;
        if (spaceId !== fixed.spaceId || (!owner && (!agent || agent.principalId === ownerId))) fail('FORBIDDEN');
        const scope = Object.freeze({ ...fixed, principalId: owner ? ownerId : agent!.principalId,
          owner, placementGeneration, policyVersion, readOnly });
        const check = () => {
          if (scope.signal?.aborted || now() >= scope.deadline) fail('BACKPRESSURE');
          if (revoked.has(credential.credentialId) || scope.policyVersion !== policyVersion ||
            (agent?.expiresAt !== undefined && !(agent.expiresAt > now()))) fail('FORBIDDEN');
          if (readOnly && mode === 'write') fail('SPACE_UNAVAILABLE');
        };
        return commit(scope, check, agent, run);
      });
    }
  };
}

function memoryTx(db: State, scope: DriveAdmission, check: () => void, agent: MemoryDriveAgent | undefined,
  now: () => number, cursors: DriveCursors, receiptTtlMs: number) {
  const { credential: { credentialId }, spaceId, owner } = scope;
  const published = db.feed.length;
  const active = (expires: string) => Date.parse(expires) > now();
  const admitted: DriveAccess[] = [];
  const visible = (root: DriveRoot, capability?: DriveAccess['capability']) => owner || (!root.reserved &&
    !!agent?.access.some(a => a.collectionId === root.collectionId && (!capability || a.capability === capability)));
  function requireAccess(access: readonly DriveAccess[]) {
    check();
    for (const a of access) {
      const root = db.roots.get(a.collectionId);
      if (!root || !visible(root)) fail('NOT_FOUND');
      if (!['files:read', 'files:write', 'files:admin'].includes(a.capability) || !visible(root, a.capability))
        fail('FORBIDDEN');
    }
  }
  function page<T>(request: DriveCursorPage, cursor: string | undefined, items: T[],
    tuple: (item: T) => [string, string]) {
    const compare = (a: string[], b: string[]) => byBytes(a[0], b[0]) || byBytes(a[1], b[1]);
    const after: string[] | undefined = cursor === undefined ? undefined : JSON.parse(cursors.open(scope, request, cursor));
    const sorted = items.filter(i => !after || compare(tuple(i), after) > 0).sort((a, b) => compare(tuple(a), tuple(b)));
    return { items: sorted.slice(0, 100), nextCursor: sorted.length > 100
      ? cursors.seal(scope, request, JSON.stringify(tuple(sorted[99]))) : null };
  }
  function rootOf(id: string) {
    const root = db.roots.get(id);
    return root && root.deletedAt === null ? root : null;
  }
  function chain({ collectionId, parentId }: Parent, exclude?: string) {
    if (!rootOf(collectionId)) return null;
    const seen = new Set<string>();
    const path: DriveNode[] = [];
    while (parentId !== null) {
      if (seen.has(parentId) || parentId === exclude) fail('INVALID_ARGUMENT');
      seen.add(parentId);
      const node: DriveNode | undefined = db.nodes.get(key(collectionId, parentId));
      if (!node || node.deletedAt !== null || node.kind !== 'folder') return null;
      path.push(node);
      parentId = node.parentId;
    }
    return path.reverse();
  }
  function lookup(ref: NodeRef, deleted = false) {
    const node = db.nodes.get(nodeKey(ref));
    return node && (node.deletedAt !== null) === deleted && chain(node) ? node : null;
  }
  function children({ collectionId, parentId }: Parent, deleted = false) {
    return [...db.nodes.values()].filter(n => n.collectionId === collectionId && n.parentId === parentId &&
      (n.deletedAt !== null) === deleted);
  }
  function child(name: NamedChild) {
    return chain(name) && (children(name).find(n => n.name === driveName(name.nameKey)) ?? null);
  }
  function rootFree(name: string, except?: NodeRef | { collectionId: string }) {
    for (const r of db.roots.values()) {
      if (r.deletedAt !== null) continue;
      if (!r.reserved) {
        if (r.name === name && !(except && !('nodeId' in except) && except.collectionId === r.collectionId))
          fail('ALREADY_EXISTS');
      } else {
        const found = child({ collectionId: r.collectionId, parentId: null, nameKey: name });
        if (found && !(except && 'nodeId' in except && same(found, except))) fail('ALREADY_EXISTS');
      }
    }
  }
  function paths(target: NodeRef | { collectionId: string }, path: readonly string[]) {
    drivePath(path);
    for (const n of children({ collectionId: target.collectionId, parentId: 'nodeId' in target ? target.nodeId : null }))
      paths(n, [...path, n.name]);
  }
  function checkDeletion(collectionId: string, nodeId?: string) {
    for (const s of db.sessions.values()) {
      if (s.collectionId !== collectionId || s.state !== 'pending' || !s.result) continue;
      if (!nodeId || s.result.nodeId === nodeId ||
        chain(db.nodes.get(nodeKey(s.result))!)?.some(n => n.nodeId === nodeId)) fail('VERSION_PENDING');
    }
    for (const { target: t, credentialId: holder, expiresAt } of db.locks.values()) {
      if (t.collectionId !== collectionId || holder === credentialId || !active(expiresAt)) continue;
      const node = 'nodeId' in t ? lookup(t) : null;
      const path = 'nodeId' in t ? node && [...chain(node)!, node] : chain(t);
      if (path && (!nodeId || path.some(n => n.nodeId === nodeId))) fail('LOCKED');
    }
  }
  function saveNode(n: DriveNode, expected: number | null) {
    const old = db.nodes.get(nodeKey(n));
    const parents = chain(n, n.nodeId);
    const root = rootOf(n.collectionId);
    if (!parents || !root || (old && !chain(old))) fail('NOT_FOUND');
    assertDriveRevision(old ?? null, expected);
    if (!positive(n.revision) || n.revision !== (expected ?? 0) + 1 || (old && old.kind !== n.kind) ||
      (old && old.createdAt !== n.createdAt) || (!old && n.deletedAt !== null) ||
      driveName(n.name) !== n.name || (root.reserved && (n.parentId !== null || n.kind !== 'file'))) fail('INVALID_ARGUMENT');
    if (n.kind === 'file') {
      const prior = old?.headVersion ?? 0;
      if (n.headVersion === null || n.headVersion < prior || n.headVersion > prior + 1 ||
        (n.state !== 'verified' && n.verifiedVersion !== (old?.verifiedVersion ?? null))) fail('CONFLICT');
    }
    if (n.deletedAt === null) {
      const sibling = child({ ...n, nameKey: n.name });
      if (sibling && !same(sibling, n)) fail('ALREADY_EXISTS');
      if (root.reserved) rootFree(n.name, n);
      paths(n, [...(root.reserved ? [] : [root.name]), ...parents.map(p => p.name), n.name]);
    }
    if (old?.state === 'pending' && n.headVersion !== old.headVersion) fail('VERSION_PENDING');
    if (n.deletedAt !== null) checkDeletion(n.collectionId, n.nodeId);
    const lock = db.locks.get(nodeKey(n));
    if (lock && lock.baseRevision === old?.revision && active(lock.expiresAt)) lock.baseRevision = n.revision;
    db.nodes.set(nodeKey(n), n);
  }

  const locks = memoryLocks(db, credentialId, active, lookup, child, chain);
  const uploads = memoryUploads(db, scope, admitted, active, lookup, chain);
  const receipts = memoryReceipts(db, scope, requireAccess, now, receiptTtlMs);
  const tx: DriveTx = {
    scope,
    async now() { return now(); },
    async require(access) { requireAccess(access); admitted.push(...access); },
    async recheck() { requireAccess(admitted); },
    async allows({ collectionId, capability }) {
      check();
      const root = db.roots.get(collectionId);
      return !!root && visible(root, capability);
    },
    async enqueue(job) { db.jobs.push(job); },
    async roots(deleted, cursor) {
      return page({ operation: 'roots', collectionId: null, deleted }, cursor,
        [...db.roots.values()].filter(r => (r.deletedAt !== null) === deleted && visible(r, deleted ? 'files:admin' : undefined)),
        r => [r.name, r.collectionId]);
    },
    async root(id, deleted = false) {
      const root = db.roots.get(id);
      return root && (root.deletedAt !== null) === deleted && visible(root) ? root : null;
    },
    async assertRootNameFree(name, except) { rootFree(driveName(name), except); },
    async saveRoot(root, expected) {
      const old = db.roots.get(root.collectionId);
      if ((!old && !owner) || old?.reserved || (root.reserved && (old || root.deletedAt !== null))) fail('FORBIDDEN');
      assertDriveRevision(old ?? null, expected);
      if (!positive(root.revision) || root.revision !== (expected ?? 0) + 1) fail('INVALID_ARGUMENT');
      if (root.reserved) {
        if ([...db.roots.values()].some(r => r.reserved)) fail('ALREADY_EXISTS');
      } else if (root.deletedAt === null) {
        if (root.name !== driveName(root.name)) fail('INVALID_ARGUMENT');
        rootFree(root.name, root);
        paths(root, [root.name]);
      }
      if (root.deletedAt !== null) checkDeletion(root.collectionId);
      db.roots.set(root.collectionId, root);
    },
    async node(ref, deleted) { return lookup(ref, deleted); },
    async child(name) { return child(name); },
    async list(parent, deleted, cursor) {
      if (!chain(parent)) fail('NOT_FOUND');
      return page({ operation: 'list', collectionId: parent.collectionId, parentId: parent.parentId, deleted },
        cursor, children(parent, deleted), n => [n.name, n.nodeId]);
    },
    async ancestors(parent) { return chain(parent) ?? fail('NOT_FOUND'); },
    async subtree(ref, limit) {
      if (!positive(limit)) fail('INVALID_ARGUMENT');
      const rows = [lookup(ref) ?? fail('NOT_FOUND')];
      for (const n of rows) {
        for (const sub of children({ collectionId: n.collectionId, parentId: n.nodeId })) {
          if (rows.length >= limit) fail('SUBTREE_TOO_LARGE', { limit });
          rows.push(sub);
        }
      }
      return rows;
    },
    async checkPaths(target, path) { paths(target, path); },
    async saveNode(node, expected) { saveNode(node, expected); },
    async appendHistory(h) {
      const n = h.snapshot;
      if ('nodeId' in n) {
        const id = versionKey(n, n.revision);
        if (db.nodeHistory.has(id)) fail('CONFLICT');
        db.nodeHistory.set(id, { ...h, snapshot: n });
      } else {
        const id = key(n.collectionId, n.revision);
        if (db.rootHistory.has(id)) fail('CONFLICT');
        db.rootHistory.set(id, { ...h, snapshot: n });
      }
    },
    async nodeHistory(ref, rev) { return lookup(ref) && (db.nodeHistory.get(versionKey(ref, rev)) ?? null); },
    async rootHistory(id, rev) { return rootOf(id) && (db.rootHistory.get(key(id, rev)) ?? null); },
    async version(ref, v) { return lookup(ref) && (db.versions.get(versionKey(ref, v)) ?? null); },
    async versions(ref, cursor) {
      if (!lookup(ref)) fail('NOT_FOUND');
      const items = [...db.versions.values()].filter(v => same(v, ref)).map(({ sessionId, ...v }) => {
        void sessionId;
        return v;
      });
      return page({ operation: 'versions', collectionId: ref.collectionId, nodeId: ref.nodeId }, cursor,
        items, v => [String(Number.MAX_SAFE_INTEGER - v.version).padStart(16, '0'), '']);
    },
    async appendVersion(v) {
      const id = versionKey(v, v.version);
      if (!positive(v.version) || db.versions.has(id) || lookup(v)?.kind !== 'file' ||
        (v.version > 1 && !db.versions.has(versionKey(v, v.version - 1))) ||
        (v.sessionId !== null && [...db.versions.values()].some(old => old.sessionId === v.sessionId))) fail('CONFLICT');
      db.versions.set(id, v);
    },
    async finishVersion(ref, version, sessionId, fence, state) {
      const v = db.versions.get(versionKey(ref, version));
      const session = await uploads.session(sessionId);
      if (!v || v.sessionId !== sessionId || v.state !== 'pending' || session?.fence !== fence ||
        session.state !== 'pending' || !session.result || !same(session.result, ref) ||
        session.result.version !== version || lookup(ref)?.headVersion !== version) fail('CONFLICT');
      v.state = state;
      v.verifiedAt = state === 'verified' ? iso(now()) : null;
    },
    receipt: receipts.receipt, saveReceipt: receipts.saveReceipt,
    async appendEvent(event) {
      if (db.feed.some(e => e.event.eventId === event.eventId)) fail('CONFLICT');
      db.feed.push({ position: db.feed.length + 1, event: { ...event, committedAt: iso(now()) } });
      await tx.enqueue({ name: 'drive.changed', eventId: event.eventId });
    },
    async feed(collectionId, after, limit) {
      if (!Number.isSafeInteger(after) || after < 0 || !positive(limit)) fail('INVALID_ARGUMENT');
      return db.feed.slice(0, published).filter(e => e.event.collectionId === collectionId && e.position > after).slice(0, limit);
    },
    ...locks, ...uploads, ...memoryBlobs(db, spaceId)
  };
  return { tx, async finalize() {
    validateState(db, active);
    receipts.finalize();
  } };
}

function memoryReceipts(db: State, scope: DriveAdmission, authorize: (a: DriveAccess[]) => void,
  now: () => number, ttl: number): Pick<DriveTx, 'receipt' | 'saveReceipt'> & { finalize(): void } {
  const reserved = new Map<string, DriveIntent>();
  /** Every view of a receipt of this transaction that was handed out. */
  const pending = new Map<string, DriveReceipt[]>();
  const replayed = new Set<DriveReceipt>();
  const identity = (i: DriveIntent) => key(scope.credential.credentialId, i.operation, i.idempotencyKey);
  const times = () => {
    const ms = now();
    return { committedAt: iso(ms), expiresAt: iso(ms + ttl) };
  };
  return {
    async receipt(intent) {
      const id = identity(intent);
      const row = db.receipts.get(id);
      if (row && (pending.has(id) || Date.parse(row.receipt.expiresAt) > now())) {
        const old = row.intent;
        authorize(driveAccess(old));
        if ((old.operation !== 'create_root' && old.sourceCollectionId !== intent.sourceCollectionId) ||
          old.destinationCollectionId !== intent.destinationCollectionId || old.requestDigest !== intent.requestDigest)
          fail('IDEMPOTENCY_MISMATCH');
        const view = { ...row.receipt, replayed: true };
        const views = pending.get(id);
        if (views) views.push(view);
        else replayed.add(row.receipt);
        return view;
      }
      if (scope.readOnly || scope.mode === 'read') fail('SPACE_UNAVAILABLE');
      if (reserved.has(id)) fail('RECEIPT_PENDING');
      reserved.set(id, intent);
      return null;
    },
    async saveReceipt(intent, result) {
      const id = identity(intent);
      if (!reserved.delete(id)) fail('CONFLICT');
      const receipt: DriveReceipt = { ...result, contractVersion: '1', receiptId: 'test-receipt-' + ++db.serial,
        spaceId: scope.spaceId, operation: intent.operation, replayed: false, ...times() };
      db.receipts.set(id, { intent, receipt });
      const copy = { ...receipt };
      pending.set(id, [copy]);
      return copy;
    },
    finalize() {
      for (const receipt of replayed) if (Date.parse(receipt.expiresAt) <= now()) fail('RECEIPT_EXPIRED');
      for (const [id, views] of pending) {
        const set = times();
        for (const receipt of [db.receipts.get(id)!.receipt, ...views]) Object.assign(receipt, set);
      }
    }
  };
}

function memoryLocks(db: State, credentialId: string, active: (expiry: string) => boolean,
  lookup: (ref: NodeRef) => DriveNode | null, child: (n: NamedChild) => DriveNode | null,
  chain: (p: Parent) => DriveNode[] | null): Pick<DriveTx, 'lock' | 'acquire' | 'bindLock' | 'release' | 'scratch' | 'saveScratch'> {
  function current(target: LockTarget) {
    const lock = db.locks.get(targetKey(target));
    return lock && active(lock.expiresAt) ? lock : null;
  }
  function owned(target: LockTarget, digest: string) {
    const lock = current(target);
    if (!lock || lock.credentialId !== credentialId || lock.tokenDigest !== digest) fail('LOCKED');
    return lock;
  }
  const scratchKey = (name: NamedChild) => key(credentialId, targetKey(name));
  return {
    async lock(target) { return current(target); },
    async acquire(lock) {
      const t = lock.target;
      for (const [id, held] of db.locks) {
        if (!active(held.expiresAt)) db.locks.delete(id);
        else if (held.tokenDigest === lock.tokenDigest) fail('LOCKED');
      }
      if (lock.credentialId !== credentialId || !active(lock.expiresAt) || current(t)) fail('LOCKED');
      if ('nodeId' in t) {
        const n = lookup(t) ?? fail('NOT_FOUND');
        assertDriveRevision(n, lock.baseRevision);
      } else {
        if (!chain(t)) fail('NOT_FOUND');
        if (child(t) || lock.baseRevision !== null) fail('LOCKED');
      }
      db.locks.set(targetKey(t), lock);
    },
    async bindLock(name, ref, digest) {
      const lock = owned(name, digest);
      const node = child(name);
      const held = current(ref);
      if (!node || !same(node, ref) || (held && held.credentialId !== credentialId)) fail('LOCKED');
      db.locks.delete(targetKey(name));
      if (!held) db.locks.set(targetKey(ref), { ...lock, target: ref, baseRevision: node.revision });
    },
    async release(target, digest) {
      owned(target, digest);
      db.locks.delete(targetKey(target));
    },
    async scratch(name) {
      const entry = db.scratch.get(scratchKey(name));
      return entry && active(entry.expiresAt) && chain(name) ? entry : null;
    },
    async saveScratch(name, entry) {
      if (!chain(name)) fail('NOT_FOUND');
      if (entry === null) db.scratch.delete(scratchKey(name));
      else {
        if (entry.credentialId !== credentialId || targetKey(entry) !== targetKey(name) ||
          !active(entry.expiresAt) || entry.bytes < 0 || !Number.isSafeInteger(entry.bytes)) fail('INVALID_ARGUMENT');
        db.scratch.set(scratchKey(name), entry);
      }
    }
  };
}

const transitions: Record<UploadState, UploadState[]> = {
  opening: ['open','failed','aborted','expired'], open: ['completing','failed','aborted','expired'],
  completing: ['open','pending','failed','aborted','expired'], pending: ['verified','failed'],
  verified: [], failed: [], aborted: [], expired: []
};
function immutableSession(s: UploadSession) {
  return key(s.collectionId, s.credentialId, s.principalId, s.policyVersion, s.placementGeneration,
    s.target.parentId, s.target.name, s.target.nodeId, s.target.expectedRevision, s.idempotencyKey, s.requestDigest,
    s.sha256, s.bytes, s.mimeType, s.stagingKey, s.partCount, s.partBytes, s.lockDigest, s.expiresAt, s.cleanedAt);
}

function memoryUploads(db: State, scope: DriveAdmission, admitted: DriveAccess[],
  active: (expiry: string) => boolean, lookup: (ref: NodeRef) => DriveNode | null,
  chain: (p: Parent) => DriveNode[] | null): Pick<DriveTx, 'opened' | 'session' | 'saveSession' | 'parts' | 'savePart'> {
  const actor = (s: UploadSession) => s.credentialId === scope.credential.credentialId && s.principalId === scope.principalId;
  const canUse = (s: UploadSession) => actor(s) &&
    admitted.some(a => a.collectionId === s.collectionId && a.capability === 'files:write');
  const existing = (id: string) => {
    const s = db.sessions.get(id);
    return s && canUse(s) ? s : null;
  };
  const parts = (id: string) => [...db.parts.values()].filter(p => p.sessionId === id)
    .sort((a, b) => a.partNumber - b.partNumber);
  return {
    async opened(idempotencyKey, collectionId, requestDigest) {
      const session = [...db.sessions.values()].find(s => actor(s) && s.idempotencyKey === idempotencyKey);
      if (!session) return null;
      if (!canUse(session)) fail('FORBIDDEN');
      if (session.collectionId !== collectionId || session.requestDigest !== requestDigest) fail('IDEMPOTENCY_MISMATCH');
      return session;
    },
    async session(id) { return existing(id); },
    async saveSession(s, expected) {
      const old = db.sessions.get(s.sessionId);
      if (!canUse(s) || (old && !canUse(old))) fail('FORBIDDEN');
      if (s.placementGeneration !== scope.placementGeneration) fail('STALE_PLACEMENT');
      if ((old?.fence ?? null) !== expected || s.fence !== (expected ?? 0) + 1 || !positive(s.fence)) fail('CONFLICT');
      if (!old) {
        if (s.policyVersion !== scope.policyVersion) fail('FORBIDDEN');
        const { collectionId, target } = s;
        if (target.nodeId !== undefined) {
          if (!positive(target.expectedRevision) || lookup({ collectionId, nodeId: target.nodeId })?.kind !== 'file')
            fail('INVALID_ARGUMENT');
        } else if (target.name !== driveName(target.name) || !chain({ collectionId, parentId: target.parentId })) {
          fail('INVALID_ARGUMENT');
        }
        if (s.result !== null || s.state !== 'opening' || !positive(s.bytes) || !positive(s.partBytes) || s.partBytes < driveBounds.minPartBytes ||
          s.partCount !== Math.ceil(s.bytes / s.partBytes) || s.partCount > driveBounds.maxParts) fail('INVALID_ARGUMENT');
        if ([...db.sessions.values()].some(row => row.stagingKey === s.stagingKey ||
          (actor(row) && row.idempotencyKey === s.idempotencyKey))) fail('CONFLICT');
      } else {
        if (immutableSession(old) !== immutableSession(s) || !transitions[old.state].length ||
          (s.state !== old.state && !transitions[old.state].includes(s.state)) ||
          (old.providerUploadId !== null && old.providerUploadId !== s.providerUploadId) ||
          (old.result && (!s.result || !same(old.result, s.result) || old.result.version !== s.result.version)))
          fail('CONFLICT');
      }
      if (['opening','open','completing'].includes(s.state) && !active(s.expiresAt)) fail('UPLOAD_EXPIRED');
      if (s.state === 'completing' || (s.state === 'pending' && old?.state !== 'pending')) {
        if (!active(s.expiresAt)) fail('UPLOAD_EXPIRED');
        const rows = parts(s.sessionId);
        if (rows.length !== s.partCount || rows.some(p => p.state !== 'accepted')) fail('UPLOAD_INCOMPLETE');
      }
      if (s.state === 'pending' && !s.result) fail('CONFLICT');
      db.sessions.set(s.sessionId, s);
    },
    async parts(id) {
      if (!existing(id)) fail('NOT_FOUND');
      return parts(id);
    },
    async savePart(p, sessionFence, attempt) {
      const s = existing(p.sessionId) ?? fail('NOT_FOUND');
      if (!active(s.expiresAt)) fail('UPLOAD_EXPIRED');
      if (s.placementGeneration !== scope.placementGeneration) fail('STALE_PLACEMENT');
      if (s.state !== 'open' || s.fence !== sessionFence) fail('CONFLICT');
      const id = key(p.sessionId, p.partNumber);
      const old = db.parts.get(id);
      if (!positive(p.partNumber) || p.partNumber > s.partCount ||
        p.bytes !== Math.min(s.partBytes, s.bytes - (p.partNumber - 1) * s.partBytes)) fail('INVALID_ARGUMENT');
      if ((old?.attemptFence ?? null) !== attempt || old?.state === 'accepted' || !positive(p.attemptFence)) fail('CONFLICT');
      if (p.state === 'writing') {
        if (old && (old.sha256 !== p.sha256 || old.bytes !== p.bytes)) fail('IDEMPOTENCY_MISMATCH');
        if (old?.state === 'writing' && active(iso(db.attemptExpiry.get(id)!))) fail('RECEIPT_PENDING');
        if (p.attemptFence !== (attempt ?? 0) + 1) fail('CONFLICT');
        db.attemptExpiry.set(id, scope.deadline);
      } else if (old?.state !== 'writing' || p.attemptFence !== attempt || p.sha256 !== old.sha256) fail('CONFLICT');
      if (p.state === 'accepted' && (!p.etag || p.actualSha256 !== p.sha256)) fail('DIGEST_MISMATCH');
      db.parts.set(id, p);
    }
  };
}

function memoryBlobs(db: State, spaceId: string): Pick<DriveTx, 'blob' | 'saveBlob' | 'referenced' | 'manifest' | 'saveManifest'> {
  return {
    async blob(hash) { return db.blobs.get(hash) ?? null; },
    async saveBlob(b) {
      if (b.spaceId !== spaceId) fail('FORBIDDEN');
      const old = db.blobs.get(b.sha256);
      if (!Number.isSafeInteger(b.bytes) || b.bytes < 0 || (b.storeChecksum !== null && b.storeChecksum !== b.sha256) ||
        (old && (old.bytes !== b.bytes || old.objectKey !== b.objectKey || old.manifestSha256 !== b.manifestSha256)) ||
        [...db.blobs.values()].some(row => row.objectKey === b.objectKey && row.sha256 !== b.sha256))
        fail('DIGEST_MISMATCH');
      if (!old) db.blobs.set(b.sha256, b);
    },
    async referenced(objectKey) {
      const b = [...db.blobs.values()].find(row => row.objectKey === objectKey);
      return db.pins.has(objectKey) || [...db.sessions.values()].some(s => s.stagingKey === objectKey && s.cleanedAt === null) ||
        [...db.scratch.values()].some(s => s.objectKey === objectKey) ||
        [...db.manifests.values()].some(m => m.objectKey === objectKey) ||
        (!!b && (db.manifests.has(b.sha256) || [...db.versions.values()].some(v => v.sha256 === b.sha256)));
    },
    async manifest(hash) { return db.manifests.get(hash) ?? null; },
    async saveManifest(m) {
      if (m.spaceId !== spaceId) fail('FORBIDDEN');
      const blob = db.blobs.get(m.sha256);
      const old = db.manifests.get(m.sha256);
      if (!blob || blob.manifestSha256 !== m.manifestSha256 || m.chunkBytes !== driveBounds.chunkBytes ||
        m.chunkCount !== Math.ceil(blob.bytes / m.chunkBytes) || (old && old.objectKey !== m.objectKey) ||
        [...db.manifests.values()].some(row => row.objectKey === m.objectKey && row.sha256 !== m.sha256))
        fail('DIGEST_MISMATCH');
      if (!old) db.manifests.set(m.sha256, m);
    }
  };
}

function validateState(db: State, active: (expires: string) => boolean) {
  const paths = new Set<string>();
  for (const lock of db.locks.values()) {
    if (active(lock.expiresAt) && !('nodeId' in lock.target)) paths.add(targetKey(lock.target));
  }
  for (const session of db.sessions.values()) {
    const result = session.result;
    if (!result) continue;
    const v = db.versions.get(versionKey(result, result.version));
    if (result.collectionId !== session.collectionId || !v || v.sessionId !== session.sessionId ||
      v.state !== session.state) fail('CONFLICT');
  }
  for (const b of db.blobs.values()) {
    if (b.manifestSha256 !== null && db.manifests.get(b.sha256)?.manifestSha256 !== b.manifestSha256) fail('CONFLICT');
  }
  for (const v of db.versions.values()) {
    if ((v.state === 'verified') !== (v.verifiedAt !== null) ||
      (v.state === 'verified' && db.blobs.get(v.sha256)?.bytes !== v.bytes)) fail('CONFLICT');
    if (v.state === 'pending') {
      const s = v.sessionId && db.sessions.get(v.sessionId);
      if (!s || s.state !== 'pending' || !s.result || !same(s.result, v) || s.result.version !== v.version ||
        s.sha256 !== v.sha256 || s.bytes !== v.bytes) fail('CONFLICT');
    }
  }
  for (const n of db.nodes.values()) {
    if (n.deletedAt === null && paths.has(key(n.collectionId, n.parentId, n.name))) fail('LOCKED');
    if (n.kind === 'folder') {
      if (n.headVersion !== null || n.verifiedVersion !== null || n.state !== 'folder' ||
        n.sha256 !== null || n.bytes !== null || n.mimeType !== null) fail('CONFLICT');
      continue;
    }
    const head = n.headVersion && db.versions.get(versionKey(n, n.headVersion));
    if (!head || head.sha256 !== n.sha256 || head.bytes !== n.bytes || head.mimeType !== n.mimeType ||
      head.state !== n.state || (head.state === 'verified' && n.verifiedVersion !== head.version)) fail('CONFLICT');
    if (n.verifiedVersion !== null && (n.verifiedVersion > head.version ||
      db.versions.get(versionKey(n, n.verifiedVersion))?.state !== 'verified')) fail('CONFLICT');
  }
}
