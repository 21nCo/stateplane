import { parseRevision, type Capability, type CollectionId, type SpaceId } from '@stateplane/contracts';
import {
  canonical, canonicalJsonObject, checkReservation, compareUtf8, compatibleParsed, copyReceipt, declaredFields,
  derivedParsedValues, EngineError, externalKey, identifier, indexKind, invalid, keyIdentity, MAX_INDEX_PART_BYTES, MAX_PAGE, MAX_PAGE_BYTES,
  nextRevision, snapshotPredicates, snapshotSort, utcInstant, utf8Bytes, validateParsedDefinition, validateParsedValue,
  validVersion, type AdmittedScope, type CollectionDefinition, type CollectionRef, type CollectionVersion,
  type EngineStore, type EngineTx, type IndexValue, type Json, type Receipt, type ReceiptHandle, type ReceiptKey,
  type RecordEvent, type RecordFilter, type RecordMutation, type RecordQuery, type RecordRef, type RecordSort, type RecordState,
  type ScalarPredicate, type ScopeRef, type UniqueValue
} from '@stateplane/engine';
import { labelDefinition, type ConformanceClock, type ConformanceHost } from './conformance.js';

const spaceId = 'test-space' as SpaceId;
const credential = { kind: 'session', credentialId: 'test-credential', userPrincipalId: 'test-owner' } as const;
const grants: readonly Capability[] = ['records:read', 'records:write', 'events:read', 'schema:write'];
const denied = (): never => { throw new EngineError('FORBIDDEN'); };
const missing = (): never => { throw new EngineError('NOT_FOUND'); };
const malformed = (): never => { throw new EngineError('INVALID_ARGUMENT', 'Incomplete or mismatched mutation'); };
const live = (row?: Row) => row && !row.record.tombstone ? structuredClone(row.record) : null;
const same = (a: unknown, b: unknown) => canonical(a as Json) === canonical(b as Json);
const identity = (key: ReceiptKey) => canonical([spaceId, credential.credentialId, key.operation, key.idempotencyKey]);
const tuple = (value: UniqueValue) => canonical([value.name, value.encodedValue]);
const instant = (time: number) => new Date(time).toISOString();

interface Row {
  record: RecordState;
  indexes: readonly IndexValue[];
  unique: readonly UniqueValue[];
  order: number;
}
interface Saved { receipt: Receipt; digest: string }
interface Cursor { binding: string; expires: number; after: Row }
interface State {
  collection: CollectionVersion;
  rows: Map<string, Row>;
  receipts: Map<string, Saved>;
  events: RecordEvent[];
  delivery: Set<string>;
  cursors: Map<string, Cursor>;
  versions: CollectionDefinition[];
}
interface Staged {
  row: Row;
  operation: RecordMutation;
  unique: readonly UniqueValue[];
  reserved: boolean;
}
function limitPage(limit: number) {
  if (!validVersion(limit) || limit > MAX_PAGE) invalid();
  return limit;
}

type Scalar = string | number | boolean;
function compareValue(a: Scalar, b: Scalar, kind: string): number {
  if (typeof a === 'string' && typeof b === 'string') {
    if (kind === 'date-time') return compareUtf8(utcInstant(a).slice(0, -1), utcInstant(b).slice(0, -1));
    return compareUtf8(a, b);
  }
  return a === b ? 0 : Number(a) < Number(b) ? -1 : 1;
}
function index(row: Row, field: string) {
  const result = row.indexes.find(entry => entry.field === field);
  if (!result) throw new EngineError('SCHEMA_CONFLICT');
  return result;
}
function matches(row: Row, predicate: ScalarPredicate) {
  const entry = index(row, predicate.field);
  if (predicate.operator === 'isNull') return entry.kind === 'null';
  if (!('value' in entry) || entry.kind !== predicate.kind) return false;
  if (predicate.operator === 'in') return predicate.value.some(item => !compareValue(entry.value, item, entry.kind));
  const cmp = compareValue(entry.value, predicate.value, entry.kind);
  switch (predicate.operator) {
    case 'eq': return cmp === 0;
    case 'lt': return cmp < 0;
    case 'lte': return cmp <= 0;
    case 'gt': return cmp > 0;
    case 'gte': return cmp >= 0;
  }
}
function orderBy(sort?: RecordSort) {
  const rank = (value: IndexValue) => value.kind === 'missing' ? 0 : value.kind === 'null' ? 1 : 2;
  return (a: Row, b: Row) => {
    if (!sort) return a.order - b.order;
    const x = index(a, sort.field), y = index(b, sort.field);
    const cmp = 'value' in x && 'value' in y ? compareValue(x.value, y.value, x.kind) : rank(x) - rank(y);
    return (sort.direction === 'desc' ? -cmp : cmp) || compareUtf8(a.record.ref.id, b.record.ref.id);
  };
}

/** Isolated single-owner, single-collection record fixture. Other domains fail closed. */
export class MemoryEngineStore implements EngineStore {
  readonly collection: Readonly<CollectionRef>;
  private state: State;
  private tail = Promise.resolve();
  private closed = false;
  private readOnly = false;
  private credentialExpiresAt: number | null = null;
  constructor(private readonly clock: ConformanceClock, input: CollectionDefinition = labelDefinition,
    private readonly retentionMs = 60_000) {
    const definition = validateParsedDefinition(input);
    if (definition.version !== 1 || !validVersion(retentionMs)) invalid();
    this.collection = Object.freeze({ spaceId, collectionId: definition.slug as CollectionId });
    this.state = {
      collection: { ...this.collection, definition, kind: 'records',
        ready: declaredFields(definition.filterable, definition.sortable), pending: [] },
      rows: new Map(), receipts: new Map(), events: [], delivery: new Set(), cursors: new Map(), versions: [definition]
    };
  }
  async admit(mode: AdmittedScope['mode']): Promise<AdmittedScope> {
    return { spaceId, principalId: credential.userPrincipalId, credential: { ...credential }, mode,
      scopes: grants.map(capability => ({ ...this.collection, capability })),
      policyVersion: 1, placementGeneration: 1, deadline: this.clock.now() + 30_000 };
  }
  async close() { this.closed = true; }
  setReadOnly(value: boolean) { this.readOnly = value; }
  setCredentialExpiry(value: number | null) { this.credentialExpiresAt = value; }
  /** Seed the last safe revision without replaying the entire history. */
  exhaustRevision(id: string) {
    const row = this.state.rows.get(id) ?? missing();
    row.record.revision = parseRevision(Number.MAX_SAFE_INTEGER);
  }

  async transaction<T>(input: AdmittedScope, run: (tx: EngineTx) => Promise<T>): Promise<T> {
    const { signal, ...rest } = input;
    const scope = { ...structuredClone(rest), signal };
    const release = await this.turn(scope);
    try { return await this.isolated(scope, run); }
    finally { release(); }
  }
  /** Transactions run one at a time, in order. Poll, because a controlled clock sets no timer. */
  private async turn({ deadline, signal }: AdmittedScope): Promise<() => void> {
    let release!: () => void, ready = false;
    const prior = this.tail.then(() => { ready = true; });
    this.tail = new Promise<void>(resolve => { release = resolve; });
    while (!ready) {
      if (signal?.aborted || this.clock.now() >= deadline) {
        void prior.then(release);
        throw new EngineError('RATE_LIMITED');
      }
      await Promise.race([prior, new Promise(resolve => { setTimeout(resolve, 5); })]);
    }
    return release;
  }

  private async isolated<T>(scope: AdmittedScope, run: (tx: EngineTx) => Promise<T>): Promise<T> {
    const now = () => this.clock.now();
    const target = this.collection;
    const sameCollection = (ref: CollectionRef) => ref.spaceId === target.spaceId && ref.collectionId === target.collectionId;
    function allows(ref: CollectionRef, capability: Capability) {
      return sameCollection(ref) && scope.scopes.some(item => sameCollection(item) && item.capability === capability);
    }
    function requireAccess(ref: CollectionRef, capability: Capability) {
      if (!allows(ref, capability)) denied();
    }
    const recheck = () => {
      if (this.closed || scope.spaceId !== spaceId || scope.credential.kind !== 'session' ||
        scope.credential.credentialId !== credential.credentialId || scope.principalId !== credential.userPrincipalId ||
        scope.credential.userPrincipalId !== scope.principalId || scope.policyVersion !== 1 ||
        !['read', 'write', 'replay'].includes(scope.mode)) denied();
      if (scope.placementGeneration !== 1) throw new EngineError('STALE_PLACEMENT');
      if (this.readOnly && scope.mode === 'write') throw new EngineError('SPACE_UNAVAILABLE');
      if (this.credentialExpiresAt !== null && now() >= this.credentialExpiresAt) denied();
      if (scope.signal?.aborted || !validVersion(scope.deadline) || now() >= scope.deadline) throw new EngineError('RATE_LIMITED');
      if (scope.scopes.some(item => !sameCollection(item) || !grants.includes(item.capability))) denied();
    };
    recheck();
    const state = structuredClone(this.state);
    const { rows, receipts, events, cursors } = state;
    const pending = new Map<string, ReceiptKey['operation']>(), deleting = new Set<string>();
    const finalizers: Array<(time: number) => void> = [];
    const replayed = new Set<Saved>();
    let staged: Staged | undefined, preimageId: string | undefined;
    let open = true, sealed = false, committed = false, failed = false, failure: unknown;
    // Keep the flag apart from the reason, which a callback may leave empty.
    function fail(error: unknown) { if (!failed) { failed = true; failure = error; } }
    let mutations = Promise.resolve();
    // Synchronous operations finish before returning a promise. Even a caught rejection poisons the unit.
    function perform<R>(fn: () => R): Promise<R> {
      try {
        if (!open) invalid('Transaction ended');
        if (failed) throw failure;
        recheck();
        return Promise.resolve(fn());
      } catch (error) {
        fail(error);
        const result = Promise.reject<R>(error);
        void result.catch(() => {});
        return result;
      }
    }
    function mutation<R>(work: (inner: EngineTx) => Promise<R>): Promise<R> {
      if (sealed) return perform(() => invalid('Transaction ended'));
      const result = mutations.then(() => {
        if (failed) throw failure;
        if (!open) invalid('Transaction ended');
        return work(inner);
      }).catch(error => { fail(error); throw error; });
      mutations = result.then(() => {}, () => {});
      return result;
    }
    const unavailable = () => perform(denied);
    function handle(receipt: Receipt, replayed: boolean): ReceiptHandle {
      return { committed() {
        if (!committed) throw new EngineError('RECEIPT_PENDING');
        return copyReceipt(receipt, replayed);
      } };
    }
    function write(ref: CollectionRef) {
      requireAccess(ref, 'records:write');
      if (scope.mode !== 'write') throw new EngineError('SPACE_UNAVAILABLE');
    }
    const policy = (ref: ScopeRef) => {
      requireAccess(ref, ref.capability);
      return { ...ref, owner: true, kind: 'records' as const, policyVersion: 1, placementGeneration: 1,
        spaceLifecycle: this.readOnly ? 'readOnly' as const : 'active' as const, collectionLifecycle: 'active' as const,
        currentUntil: this.credentialExpiresAt };
    };
    const lookup = (ref: RecordRef) => live(rows.get(ref.id));
    function readable(ref: RecordRef) {
      requireAccess(ref, 'records:read');
      if (!identifier(ref.id)) invalid();
    }
    function filter(query: RecordFilter, paging = false) {
      requireAccess(query, 'records:read');
      if (!paging && 'cursor' in query) invalid();
      const { definition, ready } = state.collection;
      const predicates = snapshotPredicates(query.predicates), sort = snapshotSort(query.sort);
      if (paging) limitPage((query as RecordQuery).limit);
      if (sort && (!definition.sortable.includes(sort.field) || !ready.includes(sort.field))) throw new EngineError('SCHEMA_CONFLICT');
      for (const { field, kind } of predicates) {
        if (!definition.filterable.includes(field) || !ready.includes(field)) throw new EngineError('SCHEMA_CONFLICT');
        const node = definition.schema.properties![field];
        if (kind !== 'null' && kind !== indexKind(node)) throw new EngineError('SCHEMA_CONFLICT');
      }
      const found = Array.from(rows.values()).filter(row => !row.record.tombstone && predicates.every(p => matches(row, p)));
      return { found, predicates, sort };
    }
    function page(limit: number, cursor?: string, predicates?: readonly ScalarPredicate[], sort?: RecordSort) {
      const binding = JSON.stringify([scope.principalId, scope.credential.credentialId, scope.policyVersion,
        scope.placementGeneration, target, state.collection.definition.version, limit, predicates, sort]);
      const saved = cursor === undefined ? undefined : cursors.get(cursor);
      if (cursor !== undefined && (!saved || binding !== saved.binding || saved.expires <= now())) throw new EngineError('CURSOR_INVALID');
      return { after: saved?.after, next(after: Row) {
        const id = crypto.randomUUID();
        cursors.set(id, { binding, after: structuredClone(after), expires: now() + 900_000 });
        return id;
      } };
    }
    const inner: EngineTx = {
      scope: Object.freeze({ ...scope, credential: Object.freeze(scope.credential),
        scopes: Object.freeze(scope.scopes.map(item => Object.freeze(item))) }),
      mutation: () => perform(() => invalid('A mutation cannot wait for another one inside itself')),
      recheck: () => perform(recheck),
      policy: refs => perform(() => refs.map(policy)),
      // recheck() admits only the owner, and the owner discovers the collection under any grant.
      collection: ref => perform(() => sameCollection(ref) ? structuredClone(state.collection) : denied()),
      collections: (limit, after) => perform(() => {
        limitPage(limit);
        return (after === undefined || compareUtf8(target.collectionId, after) > 0)
          ? [structuredClone(state.collection)] : [];
      }),
      define: change => perform(() => {
        requireAccess(change, 'schema:write');
        if (scope.mode !== 'write') denied();
        if (change.expectedVersion !== null && !validVersion(change.expectedVersion)) invalid();
        const previous = state.collection;
        const definition = validateParsedDefinition(change.definition, change.expectedVersion === null ? undefined : Infinity);
        if (definition.slug !== target.collectionId || (change.expectedVersion === null && definition.version !== 1))
          throw new EngineError('SCHEMA_UNSUPPORTED');
        if (staged || change.expectedVersion !== previous.definition.version) throw new EngineError('SCHEMA_CONFLICT');
        compatibleParsed(previous.definition, definition);
        validateParsedDefinition(definition); // The limit of indexed fields comes last.
        const pendingFields = declaredFields(definition.filterable, definition.sortable).filter(field => !previous.ready.includes(field));
        state.collection = { ...previous, definition, pending: pendingFields };
        state.versions.push(definition);
        return structuredClone(state.collection);
      }),
      record: ref => perform(() => {
        readable(ref);
        return lookup(ref);
      }),
      preimage: ref => perform(() => {
        write(ref);
        const changing = Array.from(pending.values()).some(operation => !operation.endsWith('create'));
        if (staged || !changing || (preimageId ?? ref.id) !== ref.id) malformed();
        preimageId = ref.id;
        return lookup(ref);
      }),
      byKey: key => perform(() => {
        requireAccess(key, 'records:read');
        const normalized = keyIdentity(key.mode, key.normalizedKey);
        for (const row of rows.values())
          if (row.record.keyMode === key.mode && row.record.normalizedKey === normalized) return live(row);
        return null;
      }),
      receipt: (key, ref) => perform(() => {
        requireAccess(ref, 'records:write');
        if (scope.mode === 'read') denied();
        if (!identifier(key.idempotencyKey) || utf8Bytes(key.idempotencyKey) > MAX_INDEX_PART_BYTES ||
          !/^(batch:)?(create|replace|patch|delete)$/.test(key.operation)) invalid();
        const id = identity(key), saved = receipts.get(id);
        if (saved && (!saved.receipt.expiresAt || replayed.has(saved) || Date.parse(saved.receipt.expiresAt) > now())) {
          replayed.add(saved);
          return { state: 'replay' as const, collectionId: target.collectionId, requestDigest: saved.digest,
            receipt: handle(saved.receipt, true) };
        }
        if (scope.mode !== 'write') throw new EngineError('SPACE_UNAVAILABLE');
        if (pending.has(id)) throw new EngineError('RECEIPT_PENDING');
        pending.set(id, key.operation);
        return { state: 'new' as const };
      }),
      compareAndSet: change => perform(() => {
        write(change);
        if (staged || !pending.size) malformed();
        if (change.expectedSchemaVersion !== state.collection.definition.version) throw new EngineError('SCHEMA_CONFLICT');
        const creating = change.operation === 'create', deletingRecord = change.operation === 'delete';
        const id = creating ? 'record-' + (rows.size + 1) : change.recordId;
        if ((preimageId ?? id) !== id) malformed();
        const old = rows.get(id);
        const revision = creating ? parseRevision(1) : nextRevision(old?.record ?? null, change.expectedRevision);
        const external = creating && change.normalizedExternalKey !== undefined ? externalKey(change.normalizedExternalKey) : undefined;
        const canonicalData = deletingRecord ? old!.record.canonicalData : canonicalJsonObject(change.canonicalData);
        const record: RecordState = {
          ref: { ...target, id }, revision, canonicalData, tombstone: deletingRecord, schemaVersion: change.expectedSchemaVersion,
          keyMode: old?.record.keyMode ?? (external === undefined ? 'generated' : 'external'),
          normalizedKey: old?.record.normalizedKey ?? external ?? id
        };
        const row: Row = { record, order: old?.order ?? rows.size, indexes: deletingRecord ? [] : structuredClone(change.indexes),
          unique: old?.unique ?? [] };
        let unique: readonly UniqueValue[] = row.unique;
        if (!deletingRecord) {
          const data = JSON.parse(canonicalData);
          validateParsedValue(data, state.collection.definition.schema);
          const derived = derivedParsedValues(data, state.collection.definition);
          if (!same(row.indexes, derived.indexes)) malformed();
          unique = derived.unique;
        } else if (!deleting.delete(id)) malformed();
        rows.set(id, row);
        staged = { row, operation: change.operation, unique, reserved: false };
        return structuredClone(record);
      }),
      reserveKeys: change => perform(() => {
        write(change.ref);
        const item = staged ?? malformed();
        const { record } = item.row;
        if (item.reserved || record.ref.id !== change.ref.id || record.revision !== change.revision ||
          record.tombstone !== (change.mode === 'retain')) malformed();
        if (change.mode === 'replace' && !same(item.unique, change.unique)) malformed();
        const others = Array.from(rows.values()).filter(row => row !== item.row);
        if (others.some(row => row.record.keyMode === record.keyMode && row.record.normalizedKey === record.normalizedKey))
          throw new EngineError('KEY_RESERVED');
        for (const value of item.unique) {
          const holder = others.find(row => row.unique.some(taken => tuple(taken) === tuple(value)));
          if (holder) checkReservation(holder.record);
        }
        item.row.unique = item.unique;
        item.reserved = true;
      }),
      appendFacts: change => perform(() => {
        write(change.ref);
        const item = staged ?? malformed(), { record } = item.row;
        const id = identity(change.key), operation = item.operation;
        if (!pending.delete(id) || !item.reserved || change.ref.id !== record.ref.id || change.revision !== record.revision ||
          (change.key.operation !== operation && change.key.operation !== 'batch:' + operation) ||
          !/^[0-9a-f]{64}$/.test(change.requestDigest)) malformed();
        const receipt: Receipt = {
          contractVersion: '1', receiptId: 'receipt-' + (events.length + finalizers.length + 1), spaceId, ref: { kind: 'record', id: record.ref.id },
          operation, beforeRevision: operation === 'create' ? null : record.revision - 1, revision: record.revision,
          schemaVersion: record.schemaVersion, committedAt: '', expiresAt: '', replayed: false,
          projection: { generation: scope.placementGeneration, state: 'pending' }
        };
        receipts.set(id, { receipt, digest: change.requestDigest });
        finalizers.push(time => {
          receipt.committedAt = instant(time);
          receipt.expiresAt = instant(time + this.retentionMs);
          const eventId = 'event-' + (events.length + 1);
          events.push({ eventId, recordId: record.ref.id, revision: record.revision, operation,
            schemaVersion: record.schemaVersion, committedAt: receipt.committedAt });
          state.delivery.add(eventId);
        });
        staged = preimageId = undefined;
        return handle(receipt, false);
      }),
      query: query => perform(() => {
        const { found, predicates, sort } = filter(query, true), compare = orderBy(sort);
        const { after, next } = page(query.limit, query.cursor, predicates, sort);
        const records: RecordState[] = [];
        let bytes = 0, last: Row | undefined;
        for (const row of found.sort(compare)) {
          if (after && compare(row, after) <= 0) continue;
          bytes += utf8Bytes(row.record.canonicalData);
          if (records.length >= query.limit || bytes > MAX_PAGE_BYTES)
            return { records, nextCursor: next(last!), schemaVersion: state.collection.definition.version };
          records.push(structuredClone(row.record));
          last = row;
        }
        return { records, nextCursor: null, schemaVersion: state.collection.definition.version };
      }),
      count: query => perform(() => filter(query).found.length),
      exists: query => perform(() => filter(query).found.length > 0),
      events: query => perform(() => {
        requireAccess(query, 'events:read');
        limitPage(query.limit);
        const start = query.cursor === undefined ? 0 : events.findIndex(event => event.eventId === query.cursor) + 1;
        if (query.cursor !== undefined && !start) throw new EngineError('CURSOR_INVALID');
        const found = events.slice(start, start + query.limit);
        return { events: structuredClone(found), nextCursor: found.at(-1)?.eventId ?? query.cursor ?? null };
      }),
      projection: ref => perform(() => {
        readable(ref);
        const { record } = rows.get(ref.id) ?? missing();
        return { revision: record.revision, generation: scope.placementGeneration, state: 'pending' as const, failureCode: null };
      }),
      applyLinks: change => perform(() => {
        if (change.operation !== 'deleteEndpoint' || change.endpoint.kind !== 'record') return denied();
        write(change.endpoint);
        if (!lookup(change.endpoint)) missing();
        deleting.add(change.endpoint.id);
        return null;
      }),
      endpoints: refs => perform(() => refs.map(ref => {
        requireAccess(ref, 'records:read');
        if (ref.kind !== 'record') return denied();
        return { ...ref, revision: (lookup(ref) ?? missing()).revision };
      })),
      mutateGrant: unavailable, evidence: unavailable, extraction: unavailable, claim: unavailable, claims: unavailable,
      appendClaim: unavailable, link: unavailable, links: unavailable
    };
    // The callback's handle ends with the callback. Mutations admitted before that finish on the inner one.
    const tx = Object.fromEntries(Object.entries(inner).map(([name, member]) => [name,
      name === 'mutation' ? mutation : typeof member !== 'function' ? member : (...args: unknown[]) => sealed
        ? Promise.reject(new EngineError('INVALID_ARGUMENT', 'Transaction ended'))
        : (member as (...args: unknown[]) => unknown)(...args)])) as unknown as EngineTx;
    try {
      let result: T;
      // Also when the callback throws: its error wins, but only after the admitted mutations have settled.
      try { result = await run(tx); }
      finally { sealed = true; await mutations; }
      open = false;
      if (failed) throw failure;
      if (staged || pending.size || deleting.size) malformed();
      recheck();
      const time = now();
      for (const finalize of finalizers) finalize(time);
      for (const { receipt } of replayed)
        if (Date.parse(receipt.expiresAt) <= time) throw new EngineError('RECEIPT_EXPIRED');
      this.state = state;
      committed = true;
      return result;
    } finally { open = false; }
  }
}

export const memoryHost: ConformanceHost = {
  clock() {
    let time = Date.UTC(2026, 0, 1);
    return { now: () => time, async advance(ms) {
      if (!Number.isSafeInteger(ms) || ms < 0 || !Number.isSafeInteger(time + ms)) invalid();
      time += ms;
    } };
  },
  async open(clock, definition) {
    const store = new MemoryEngineStore(clock, definition);
    return { store, collection: store.collection, admit: mode => store.admit(mode), close: () => store.close() };
  }
};
