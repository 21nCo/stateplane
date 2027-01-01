import { createHash, randomUUID } from 'node:crypto';
import pg from 'pg';
import { BlobWriteError, checkExtraction, classifyError, ExtractionError, extractionBounds, parserFor } from '@stateplane/application';
import type { BlobStore, ExtractionSegment, TextExtraction, TextParser } from '@stateplane/application';
import type { Capability, VerifiedCredential } from '@stateplane/contracts';
import { commitBeforeDeadline, CommitNotSentDeadlineExceeded } from './commit-deadline.js';
import { AuthorityError, AuthorityTransaction, clientReadTimedOut, CommitOutcomeUnknownError, linkRestricted } from './index.js';
import type { AuthorityScope } from './index.js';
import { acceptsInProcessObjects, includes, isInProcessProxy, scalarString, utcInstant } from './schema.js';
import { apply, ceil, createObject, hasOwn, isArray, isSafeInteger, max, min, monotonicNow, NativeError, NativePromise, ObjectPrototype, ownDescriptor,
  observe, ownKeys, parseJson, prototypeOf, race, startTimer, stopTimer, wallNow as now } from './intrinsics.js';
import type { PostgresSpaces } from './spaces.js';

/** One cell's authority pool and original-bytes store. */
export interface SourceCell { pool: Pick<pg.Pool, 'connect'>; originals: BlobStore }
/** A cell whose store also lists one prefix a page at a time. Erasure and the sweep need it. */
export interface ReconcilerCell extends SourceCell {
  originals: BlobStore & {
    listPrefix(prefix: string, limit: number, cursor?: string): Promise<{ keys: string[]; cursor?: string }>;
  };
}
export interface OriginalView {
  /** True when no bytes were fetched; `sha256` and `byteSize` are then null. */
  referenceOnly: boolean; sha256: string | null; byteSize: number | null; mimeType: string | null;
  capturedAt: string; observedAt: string;
}
export interface SourceView {
  sourceId: string; collectionId: string; locator: string | null; createdBy: string; createdAt: string;
  original: OriginalView; replayed: boolean;
}
export interface UploadGrantView {
  grantId: string; collectionId: string; mimeType: string; maxBytes: number; sha256: string | null;
  issuedAt: string; expiresAt: string; revokedAt: string | null; finalizedAt: string | null; sourceId: string | null;
}
export interface UploadAttemptView { grantId: string; attemptId: string; sha256: string; bytes: number; mimeType: string }
/** One immutable extraction version; `sourceSha256` is the original digest it was parsed from. */
export interface ExtractionView {
  sourceId: string; collectionId: string; version: number; latestVersion: number; previousVersion: number | null;
  sourceSha256: string; parser: string; parserVersion: string; content: string; sourceOffsets: ExtractionSegment[];
  createdAt: string; replayed: boolean;
}

/**
 * What a deletion erased. `originalBytes`: `none` when no bytes were ever
 * held, `pending` until the blob store confirms a removal that started after
 * every write to the key could have landed (the reconciler retries it),
 * `removed` once it has. Database rows (a source's metadata, extraction text
 * and citing claims; a claim's revisions; a link's row) stay, unreadable,
 * until the space is erased; database and blob-store backups keep earlier
 * copies until their own retention ends.
 */
export interface DeletionErasure { originalBytes: 'none' | 'pending' | 'removed'; metadata: 'retained'; backups: 'retained' }
/** The report of a deletion that held no blob-store bytes: a claim's or a link's. */
export const rowsRetained: Readonly<DeletionErasure> = Object.freeze({ originalBytes: 'none', metadata: 'retained', backups: 'retained' });
export interface SourceDeletion {
  sourceId: string; collectionId: string; deletedAt: string; replayed: boolean; erasure: DeletionErasure;
}

/** Initial bounds; docs/evidence-storage.md records the evidence for each. */
export const sourceBounds = Object.freeze({
  textBytes: 1_048_576, uploadBytes: 26_214_400, grantSeconds: 300, maxGrantSeconds: 900,
  textGrantSeconds: 60, reconcileGraceSeconds: 300
});
const REQUEST_BUDGET_MS = 30_000;
const STATEMENT_MS = 5_000;
const LOCK_MS = 2_000;
const sha256Pattern = /^[0-9a-f]{64}$/;
const mimePattern = /^[a-z0-9][a-z0-9!#$&^_.+-]{0,126}\/[a-z0-9][a-z0-9!#$&^_.+-]{0,126}$/;
// Decisions on caller input use intrinsics captured at module load, so a later
// change to an inherited method or a global cannot alter what a request means.
const stringify = JSON.stringify;
const nativeIndexOf = String.prototype.indexOf;
const nativeSlice = String.prototype.slice;
const nativeTrim = String.prototype.trim;
const nativeLowerCase = String.prototype.toLowerCase;
const nativeStartsWith = String.prototype.startsWith;
const nativeRegexExec = RegExp.prototype.exec;
const matches = (pattern: RegExp, value: string) => apply(nativeRegexExec, pattern, [value]) !== null;
const startsWith = (value: string, prefix: string) => apply(nativeStartsWith, value, [prefix]) as boolean;
/** `JSON.stringify` of a string list, read by own index rather than through the array's iterator or `toJSON`. */
export function serialized(parts: readonly string[]): string {
  let text = '[';
  for (let i = 0; i < parts.length; i++) text += (i ? ',' : '') + stringify(ownDescriptor(parts, i)!.value);
  return `${text}]`;
}
export type Db = pg.PoolClient;
type Key = [spaceId: string, collectionId: string, grantId: string, attemptId: string];
/** `also` is a second capability the call needs on the same collection, checked like the first. */
interface Admitted { cell: SourceCell; ownerPrincipalId: string; scope: AuthorityScope; capability: Capability; also?: Capability }
interface Wanted {
  sourceId: string; locator: string | null; capturedAt: string | null;
  referenceOnly: boolean; sha256: string | null; mimeType: string | null;
}

const spaceSegment = (spaceId: string) => Buffer.from(spaceId, 'utf8').toString('base64url');
/**
 * Each attempt promotes its bytes to a key of its own, which `original_objects`
 * records when the attempt commits. No other attempt ever writes or deletes it.
 */
export const originalKey = (spaceId: string, grantId: string, attemptId: string) =>
  `originals/${spaceSegment(spaceId)}/${grantId}/${attemptId}`;
const stagingKey = (spaceId: string, grantId: string, attemptId: string) =>
  `staging/${spaceSegment(spaceId)}/${grantId}/${attemptId}`;
export const digest = (value: string | Uint8Array) => createHash('sha256').update(value).digest('hex');
const derivedSourceId = (parts: readonly string[]) => `src_${digest(serialized(parts))}`;
export const lockKey = (parts: readonly string[]) => serialized(parts);
export const iso = (value: unknown) => value === null || value === undefined ? null : new Date(value as string).toISOString();
const pgCode = (error: unknown) => (error as { code?: unknown })?.code;

export function invalid(message?: string): never { throw new AuthorityError('INVALID_ARGUMENT', message); }
/** True for an object the runtime cannot inspect without running caller code: any proxy, or every object without a detector. */
export const untrusted = (value: object) => !acceptsInProcessObjects || isInProcessProxy(value);
/**
 * Snapshot a request: a plain object (prototype `Object.prototype` or null)
 * whose own members are all enumerable data fields with allowed string keys.
 * A proxy is refused before any reflective read can run its traps, and no
 * accessor is invoked. A field given as `undefined` is supplied, not omitted,
 * so it is refused like any other invalid value. Keys and lists are read by
 * own index, never through an inherited iterator or array method.
 * `trustedParsed` admits ordinary data this process just parsed from JSON
 * text, so a runtime without a proxy detector still accepts serialized input.
 */
export function fields(value: unknown, allowed: readonly string[], required: readonly string[],
  trustedParsed = false): Record<string, unknown> {
  if (!value || typeof value !== 'object' || (!trustedParsed && untrusted(value)) || isArray(value)) invalid();
  const prototype = prototypeOf(value);
  if (prototype !== ObjectPrototype && prototype !== null) invalid();
  const copy: Record<string, unknown> = createObject(null);
  const keys = ownKeys(value);
  for (let i = 0; i < keys.length; i++) {
    const key = ownDescriptor(keys, i)!.value as PropertyKey;
    if (typeof key !== 'string' || !includes(allowed, key)) invalid();
    const descriptor = ownDescriptor(value, key);
    if (!descriptor?.enumerable || !hasOwn(descriptor, 'value') || descriptor.value === undefined) invalid();
    copy[key] = descriptor.value;
  }
  for (let i = 0; i < required.length; i++) if (!hasOwn(copy, ownDescriptor(required, i)!.value)) invalid();
  return copy;
}
/** Well-formed Unicode text without NUL, within a UTF-8 byte bound. */
export function boundedText(value: unknown, maxBytes: number): value is string {
  return typeof value === 'string' && value.length > 0 && value.length <= maxBytes && scalarString(value) &&
    Buffer.byteLength(value) <= maxBytes;
}
export const reference = (value: unknown): value is string => boundedText(value, 256);
/** The lowercase type/subtype essence of a media type; parameters are dropped. */
function mimeEssence(value: unknown): string {
  if (typeof value !== 'string' || value.length > 512) invalid('Invalid MIME type');
  const end = apply(nativeIndexOf, value, [';']) as number;
  const type = end < 0 ? value : apply(nativeSlice, value, [0, end]) as string;
  const essence = apply(nativeLowerCase, apply(nativeTrim, type, []), []) as string;
  if (!matches(mimePattern, essence)) invalid('Invalid MIME type');
  return essence;
}
function optionalDigest(value: unknown): string | null {
  if (value === undefined) return null;
  if (typeof value !== 'string' || !matches(sha256Pattern, value)) invalid('Invalid SHA-256 digest');
  return value;
}
function optionalLocator(value: unknown): string | null {
  if (value === undefined) return null;
  if (!boundedText(value, 4096)) invalid('Invalid locator');
  return value;
}
function optionalInstant(value: unknown): string | null {
  if (value === undefined) return null;
  if (typeof value !== 'string') invalid('Invalid capturedAt');
  try { return utcInstant(value); } catch { return invalid('Invalid capturedAt'); }
}
export function idempotencyKey(value: unknown): string {
  if (!boundedText(value, 512)) invalid('Invalid idempotency key');
  return value;
}

/**
 * Each provider call or transaction during cleanup gets at most this long, so
 * one stalled call cannot hold a page.
 */
const CLEANUP_CALL_MS = 2_000;
/** `atBudget`: the caller's budget ended the call, not the per-call bound, so the work is unfinished rather than failed. */
class CleanupTimeout extends Error {
  constructor(readonly atBudget = true) { super('Upload cleanup call timed out'); }
}
/**
 * Start a cleanup call and settle with it, or fail once `CLEANUP_CALL_MS` or
 * the budget ending at `until` (a `performance.now` instant) has passed. A call
 * is never started once the budget has passed. A value that arrives later is
 * passed to `late` to release it; every cleanup call is safe to land late.
 * `budget` is the caller's own budget when `until` is a tighter bound of its own.
 * A timer can fire up to a millisecond before a fractional deadline, so the
 * call times out only once `performance.now` has reached it, and a caller that
 * then checks its budget sees it ended.
 */
async function within<T>(until: number, start: () => Promise<T>, late: (value: T) => void = () => {},
  budget = until): Promise<T> {
  if (monotonicNow() >= until) throw new CleanupTimeout(monotonicNow() >= budget);
  const pending = start();
  let timedOut = false;
  observe(pending, value => { if (timedOut) late(value); });
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = min(until, monotonicNow() + CLEANUP_CALL_MS);
  const atBudget = budget <= deadline;
  const timeout = new NativePromise<never>((_, reject) => {
    const expire = () => {
      const left = deadline - monotonicNow();
      if (left > 0) timer = startTimer(expire, ceil(left));
      else { timedOut = true; reject(new CleanupTimeout(atBudget)); }
    };
    timer = startTimer(expire, max(0, deadline - monotonicNow()));
  });
  try { return await race([pending, timeout]); } finally { stopTimer(timer); }
}

/**
 * Give `client` back to its pool once, never throwing, so the caller's own outcome stands. A pool 'release' listener
 * that throws (driver-pool behaviour, outside the documented guarantee) leaves the session checked out of the pool, so
 * it is closed instead and runs no further statement.
 */
export function handBack(client: Pick<pg.PoolClient, 'release'>, discard?: boolean): void {
  try { client.release(discard); }
  catch {
    try { observe((client as Pick<pg.PoolClient, 'release'> & Pick<pg.Client, 'end'>).end()); } catch { /* already closed */ }
  }
}

/**
 * Run one transaction under the authority's budget. A COMMIT the server
 * refused for a constraint or serialization error rolled back; any other
 * missing acknowledgement leaves the outcome unknown. Every read that follows
 * an advisory or row lock here must see rows committed before that lock was
 * granted, so the isolation level is fixed rather than the session default.
 * A session that may still hold an open transaction or an unanswered
 * statement, after a BEGIN without a reply, a read timeout or an
 * unacknowledged COMMIT, is discarded rather than returned to the pool.
 * A read timeout or lost session before COMMIT is sent committed nothing,
 * so it is a retryable provider failure, never an unknown outcome.
 *
 * A cleanup transaction passes its page's `until` instead: it is one cleanup
 * call, so none starts after `until`, and acquiring its session, its
 * statements, its COMMIT and any ROLLBACK all end by `until` or
 * `CLEANUP_CALL_MS`, on the one `performance.now` clock its caller's phase
 * deadlines use. A session cut off mid-statement or mid-ROLLBACK, or whose
 * ROLLBACK could not start before `until`, is discarded. So is one whose
 * COMMIT could not be sent, or was not acknowledged, by then: every cleanup
 * statement is safe to land late, so that is a `CleanupTimeout`, unfinished
 * when `until` ended it and a reported stall when `CLEANUP_CALL_MS` did.
 * Its server timeouts round up, so they never fire before `until` does.
 */
export async function transact<T>(pool: Pick<pg.Pool, 'connect'>, fn: (db: Db) => Promise<T>, until?: number): Promise<T> {
  const end = until === undefined ? undefined : min(until, monotonicNow() + CLEANUP_CALL_MS);
  const remaining = () => end === undefined ? REQUEST_BUDGET_MS : max(1, ceil(end - monotonicNow()));
  if (end !== undefined && monotonicNow() >= end) throw new CleanupTimeout(monotonicNow() >= until!);
  const deadline = now() + REQUEST_BUDGET_MS;
  const client = end === undefined ? await pool.connect() :
    await within(end, () => pool.connect(), late => handBack(late), until);
  let beginAttempted = false;
  let begun = false;
  let discard = false;
  let lost = false;
  let commitSent = false;
  const onError = () => { discard = true; lost = true; };
  client.on?.('error', onError);
  try {
    beginAttempted = true;
    const work = async () => {
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED'); begun = true;
      await client.query(`SET LOCAL statement_timeout = '${min(STATEMENT_MS, remaining())}ms'`);
      await client.query(`SET LOCAL lock_timeout = '${min(LOCK_MS, remaining())}ms'`);
      // Awaited, so the result never reaches this promise through a lookup of its `then`.
      return await fn(client);
    };
    // Only the caller's own budget makes a cut-off call unfinished; the per-call bound is a stall.
    const result = end === undefined ? await work() : await within(end, work, () => {}, until);
    begun = false;
    try {
      if (end === undefined) await commitBeforeDeadline(client, deadline, () => { commitSent = true; });
      else await within(end, () => { commitSent = true; return client.query('COMMIT'); }, () => {}, until);
    } catch (error) {
      discard = true;
      if (error instanceof CleanupTimeout) throw error;
      if (error instanceof CommitNotSentDeadlineExceeded) throw new AuthorityError('RATE_LIMITED', 'Request time budget exceeded');
      // COMMIT never reached the session, so nothing committed: retryable, never an unknown outcome.
      if (!commitSent) throw new AuthorityError('PROVIDER_UNAVAILABLE', 'Database session failed before commit; retry the request', undefined, true);
      // Migration 041's commit-time check: the transition reached COMMIT after its grant expired, so it rolled back.
      if (error instanceof pg.DatabaseError && error.constraint === 'source_upload_attempts_expiry') throw grantExpired();
      if (error instanceof pg.DatabaseError && matches(/^(?:23|40)/, error.code ?? '')) throw error;
      throw new CommitOutcomeUnknownError(error);
    }
    return result;
  } catch (error) {
    if (begun && !clientReadTimedOut(error) && !(error instanceof CleanupTimeout)) {
      const rollback = () => client.query('ROLLBACK');
      try { await (end === undefined ? rollback() : within(end, rollback, () => {}, until)); } catch { discard = true; }
    }
    else if (beginAttempted) discard = true;
    if (pgCode(error) === '57014') throw new AuthorityError('RATE_LIMITED', 'Database statement time limit exceeded');
    if (pgCode(error) === '55P03') throw new AuthorityError('BACKPRESSURE', 'Database lock budget exceeded');
    if (!commitSent && !(error instanceof AuthorityError) && !(error instanceof pg.DatabaseError) &&
      (lost || clientReadTimedOut(error) || (error instanceof NativeError && error.name === 'HostProviderTimeoutError')))
      throw new AuthorityError('PROVIDER_UNAVAILABLE', 'Database session failed before commit; retry the request', undefined, true);
    throw error;
  } finally { handBack(client, discard); client.removeListener?.('error', onError); }
}

export async function writable(db: Db, scope: AuthorityScope): Promise<void> {
  const row = (await db.query(`SELECT s.lifecycle,c.lifecycle AS collection_lifecycle FROM spaces s
    JOIN collections c ON c.space_id=s.space_id WHERE s.space_id=$1 AND c.collection_id=$2`,
  [scope.spaceId, scope.collectionId])).rows[0];
  if (row?.lifecycle !== 'active' || row.collection_lifecycle !== 'active') throw new AuthorityError('SPACE_UNAVAILABLE');
}
async function capturedNotFuture(db: Db, capturedAt: string | null): Promise<void> {
  if (capturedAt === null) return;
  const row = (await db.query('SELECT $1::timestamptz <= clock_timestamp() AS past', [capturedAt])).rows[0];
  if (row?.past !== true) invalid('capturedAt is in the future');
}

/**
 * Record one evidence lifecycle event; migration 044's trigger enqueues its
 * projection invalidation in the same transaction. Returns its commit time.
 */
export async function evidenceEvent(db: Db, scope: AuthorityScope, kind: 'source' | 'claim' | 'link', entityId: string,
  revision: number, operation: 'create' | 'delete'): Promise<string> {
  const row = (await db.query(`INSERT INTO evidence_events(event_id,space_id,collection_id,kind,entity_id,revision,operation,
      credential_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING committed_at`,
  [`eev_${randomUUID()}`, scope.spaceId, scope.collectionId, kind, entityId, revision, operation, scope.credentialId])).rows[0];
  return iso(row.committed_at)!;
}
/**
 * Migration 044's refusals of an evidence mutation: its endpoint guard found
 * a live restrict link, or its COMMIT-time check found the key's grants
 * lapsed after the final statement, so COMMIT rolled everything back.
 */
export function evidenceRefusal(error: unknown): unknown {
  if (linkRestricted(error)) return new AuthorityError('LINK_RESTRICTED', 'A restricting link prevents this deletion', undefined, false);
  if ((error as { constraint?: unknown })?.constraint === 'evidence_events_authority') return new AuthorityError('FORBIDDEN');
  return error;
}

/**
 * An attempt's original key is referenced only once the attempt commits, and
 * removed only once it has failed. Both states are final, so a removal can
 * never target bytes a commit relies on, however late its delete lands, and
 * it needs no lock. It must run only after the failure has committed.
 *
 * A revocation can fail an attempt while its promotion is still writing, so
 * the write may land after the removal. Promotion therefore stops at its
 * grant's expiry, the finalize that promoted removes its original again
 * whenever it fails, a failed attempt that held a digest stays due for
 * reconciliation, which removes it once more after the grace period, and the
 * sweep removes a copy that R2 confirms later still.
 */
const attemptOriginal = (key: Key) => originalKey(key[0], key[2], key[3]);
const removeOriginal = (cell: SourceCell, key: Key) => cell.originals.delete(attemptOriginal(key));
/** Make an attempt's original present, copying its verified bytes when absent, before `signal` aborts. */
async function ensureOriginal(blobs: BlobStore, key: string, sha256: string, bytes: number,
  mimeType: string, from: string | Uint8Array, signal: AbortSignal): Promise<void> {
  const existing = await beforeAbort(blobs.head(key), signal);
  if (existing && existing.bytes === bytes && existing.sha256 === sha256) return;
  const staged = typeof from === 'string' ? (await beforeAbort(blobs.get(from), signal,
    late => void late?.body.cancel().catch(() => {})))?.body : from;
  if (!staged) throw new AuthorityError('PROVIDER_UNAVAILABLE', 'Staged upload bytes are missing', undefined, false);
  if (signal.aborted) {
    if (!(staged instanceof Uint8Array)) await staged.cancel().catch(() => {});
    throw new BlobWriteError('deadline');
  }
  // The store rechecks length and digest, so corrupted staging stores nothing.
  await blobs.put(key, staged, { bytes, sha256, contentType: mimeType, signal });
}
/**
 * Settle with `pending`, or fail with a deadline error once `signal` aborts
 * first; a value that arrives after that is passed to `late` to release it.
 */
function beforeAbort<T>(pending: Promise<T>, signal: AbortSignal, late: (value: T) => void = () => {}): Promise<T> {
  let settled = false;
  const abandoned = () => { void pending.then(value => { if (!settled) late(value); }, () => {}); };
  if (signal.aborted) { abandoned(); return Promise.reject(new BlobWriteError('deadline')); }
  return new Promise<T>((resolve, reject) => {
    const abort = () => { abandoned(); reject(new BlobWriteError('deadline')); };
    signal.addEventListener('abort', abort, { once: true });
    pending.then(value => { settled = !signal.aborted; resolve(value); }, reject)
      .finally(() => signal.removeEventListener('abort', abort));
  });
}
/**
 * A deterministic or refused failure ends the attempt now; a transient one
 * leaves it for retry. A copy whose staging read was interrupted is transient.
 */
function settlesNow(error: unknown): boolean {
  if (error instanceof CommitOutcomeUnknownError) return false;
  if (error instanceof BlobWriteError) return error.reason !== 'interrupted';
  if (pgCode(error) === '23505') return true;
  return !classifyError(error, false).retryable;
}
/** Text bodies must be well-formed UTF-8; a refused body fails the write. */
function utf8Checked(body: ReadableStream<Uint8Array>): ReadableStream<Uint8Array> {
  const decoder = new TextDecoder('utf-8', { fatal: true });
  return body.pipeThrough(new TransformStream<Uint8Array, Uint8Array>({
    transform(chunk, controller) {
      try { decoder.decode(chunk, { stream: true }); } catch (error) { throw new BlobWriteError('content', { cause: error }); }
      controller.enqueue(chunk);
    },
    flush() {
      try { decoder.decode(); } catch (error) { throw new BlobWriteError('content', { cause: error }); }
    }
  }));
}
/** Pass stored bytes through, erroring the stream if they differ from the recorded digest or size. */
function verified(body: ReadableStream<Uint8Array>, sha256: string, bytes: number): ReadableStream<Uint8Array> {
  const hash = createHash('sha256');
  let seen = 0;
  const corrupt = () => new AuthorityError('PROVIDER_UNAVAILABLE', 'Original bytes failed verification', undefined, false);
  return body.pipeThrough(new TransformStream<Uint8Array, Uint8Array>({
    transform(chunk, controller) {
      seen += chunk.byteLength;
      if (seen > bytes) throw corrupt();
      hash.update(chunk);
      controller.enqueue(chunk);
    },
    flush() { if (seen !== bytes || hash.digest('hex') !== sha256) throw corrupt(); }
  }));
}
const failureCodes: Record<BlobWriteError['reason'], string> = {
  length: 'length_mismatch', digest: 'digest_mismatch', content: 'content_rejected',
  interrupted: 'interrupted', deadline: 'grant_expired'
};
/**
 * Promotion copies already verified bytes, so only expiry is the caller's
 * failure; an interrupted read of staging may be retried, and anything else
 * means staging no longer matches its verification.
 */
function promotionFailure(error: unknown): unknown {
  if (!(error instanceof BlobWriteError)) return error;
  if (error.reason === 'deadline') return new AuthorityError('FORBIDDEN', 'Upload grant expired');
  if (error.reason === 'interrupted')
    return new AuthorityError('PROVIDER_UNAVAILABLE', 'Reading staged upload bytes failed; retry the request', undefined, true);
  return new AuthorityError('PROVIDER_UNAVAILABLE', 'Staged upload bytes failed verification', undefined, false);
}
function uploadFailure(error: unknown): unknown {
  if (!(error instanceof BlobWriteError)) return error;
  if (error.reason === 'deadline') return new AuthorityError('FORBIDDEN', 'Upload grant expired');
  return new AuthorityError('INVALID_ARGUMENT', {
    length: 'Upload size differs from its declaration', digest: 'Upload digest does not match',
    content: 'Upload content is not valid for its MIME type', interrupted: 'Upload body failed before completion'
  }[error.reason], undefined, false);
}

const viewColumns = `s.collection_id,s.source_id,s.locator,s.principal_id,s.created_at,o.reference_only,o.sha256,
  o.byte_size,o.mime_type,o.captured_at,o.observed_at,o.object_key,e.tombstone`;
const viewSources = `FROM sources s JOIN original_objects o USING (space_id,collection_id,source_id)
  JOIN entity_refs e ON e.space_id=s.space_id AND e.collection_id=s.collection_id AND e.kind='source' AND e.entity_id=s.source_id`;
function sourceView(row: Record<string, unknown>, replayed: boolean): SourceView {
  return { sourceId: String(row.source_id), collectionId: String(row.collection_id), locator: row.locator as string | null,
    createdBy: String(row.principal_id), createdAt: iso(row.created_at)!,
    original: { referenceOnly: row.reference_only === true, sha256: row.sha256 as string | null,
      byteSize: row.byte_size === null ? null : Number(row.byte_size), mimeType: row.mime_type as string | null,
      capturedAt: iso(row.captured_at)!, observedAt: iso(row.observed_at)! }, replayed };
}
function grantView(row: Record<string, unknown>): UploadGrantView {
  return { grantId: String(row.grant_id), collectionId: String(row.collection_id), mimeType: String(row.mime_type),
    maxBytes: Number(row.max_bytes), sha256: row.expected_sha256 as string | null, issuedAt: iso(row.issued_at)!,
    expiresAt: iso(row.expires_at)!, revokedAt: iso(row.revoked_at), finalizedAt: iso(row.finalized_at),
    sourceId: row.source_id as string | null };
}
/** A live source in the scope's collection, with the key of its original bytes, which the view does not disclose. */
async function readSourceKey(db: Db, scope: AuthorityScope, sourceId: string, replayed: boolean):
  Promise<{ source: SourceView; objectKey: string | null }> {
  const row = (await db.query(`SELECT ${viewColumns} ${viewSources} WHERE s.space_id=$1 AND s.collection_id=$2 AND s.source_id=$3`,
    [scope.spaceId, scope.collectionId, sourceId])).rows[0];
  if (!row || row.tombstone) throw new AuthorityError('NOT_FOUND');
  return { source: sourceView(row, replayed), objectKey: row.object_key as string | null };
}
const readSource = async (db: Db, scope: AuthorityScope, sourceId: string, replayed: boolean) =>
  (await readSourceKey(db, scope, sourceId, replayed)).source;
/**
 * A request's source ID is derived from its credential and idempotency key, so
 * a retry finds the committed source. A different payload, or the same key
 * in another collection after that collection is authorized, is a mismatch.
 */
async function replay(db: Db, scope: AuthorityScope, wanted: Wanted): Promise<SourceView | null> {
  await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
    [lockKey(['stateplane:source', scope.spaceId, wanted.sourceId])]);
  const row = (await db.query(`SELECT ${viewColumns},
      CASE WHEN $3::timestamptz IS NULL THEN o.captured_at=o.observed_at ELSE o.captured_at=$3::timestamptz END AS same_capture
    ${viewSources} WHERE s.space_id=$1 AND s.source_id=$2`, [scope.spaceId, wanted.sourceId, wanted.capturedAt])).rows[0];
  if (!row) return null;
  if (row.collection_id !== scope.collectionId) {
    const original = new AuthorityTransaction(db, { ...scope, collectionId: row.collection_id }, 1);
    try { await original.checkScope(); } finally { original.close(); }
    throw new AuthorityError('IDEMPOTENCY_MISMATCH');
  }
  if (row.tombstone) throw new AuthorityError('NOT_FOUND');
  if (row.locator !== wanted.locator || row.reference_only !== wanted.referenceOnly || row.sha256 !== wanted.sha256 ||
    row.mime_type !== wanted.mimeType || row.same_capture !== true) throw new AuthorityError('IDEMPOTENCY_MISMATCH');
  return sourceView(row, true);
}
/** Insert a source's identity, payload and original together, after `replay` found none. */
async function insertSource(db: Db, scope: AuthorityScope, wanted: Wanted, byteSize: number | null,
  objectKey: string | null): Promise<SourceView> {
  await capturedNotFuture(db, wanted.capturedAt);
  const ids = [scope.spaceId, scope.collectionId, wanted.sourceId];
  await db.query(`INSERT INTO entity_refs(space_id,collection_id,kind,entity_id) VALUES($1,$2,'source',$3)`, ids);
  await db.query(`INSERT INTO sources(space_id,collection_id,source_id,locator,principal_id,credential_id)
    VALUES($1,$2,$3,$4,$5,$6)`, [...ids, wanted.locator, scope.principalId, scope.credentialId]);
  // One clock reading marks an unstated capture time as the observation time.
  await db.query(`WITH stamp AS (SELECT clock_timestamp() AS at)
    INSERT INTO original_objects(space_id,collection_id,source_id,reference_only,sha256,byte_size,mime_type,captured_at,observed_at,
      object_key) SELECT $1,$2,$3,$4,$5,$6,$7,COALESCE($8::timestamptz,stamp.at),stamp.at,$9 FROM stamp`,
  [...ids, wanted.referenceOnly, wanted.sha256, byteSize, wanted.mimeType, wanted.capturedAt, objectKey]);
  return readSource(db, scope, wanted.sourceId, false);
}
const grantKey = (scope: AuthorityScope, grantId: string) => [scope.spaceId, scope.collectionId, grantId];
/** A grant's lifetime is measured from its own issue time, read once from the database clock. */
async function insertGrant(db: Db, scope: AuthorityScope, grantId: string, mimeType: string, maxBytes: number,
  sha256: string | null, seconds: number): Promise<Record<string, unknown>> {
  return (await db.query(`WITH stamp AS (SELECT clock_timestamp() AS at)
    INSERT INTO source_upload_grants(space_id,collection_id,grant_id,principal_id,credential_id,mime_type,max_bytes,
      expected_sha256,issued_at,expires_at)
    SELECT $1,$2,$3,$4,$5,$6,$7,$8,stamp.at,stamp.at+make_interval(secs=>$9) FROM stamp RETURNING *`,
  [...grantKey(scope, grantId), scope.principalId, scope.credentialId, mimeType, maxBytes, sha256, seconds])).rows[0];
}
/**
 * Lock a grant. Its `deadline` is a local monotonic instant (`performance.now`)
 * no later than its expiry: the remaining lifetime the database computes is
 * added to a reading taken before the query was sent.
 */
async function lockGrant(db: Db, scope: AuthorityScope, grantId: string, ownerPrincipalId?: string): Promise<Record<string, unknown>> {
  const sent = monotonicNow();
  const row = (await db.query(`SELECT *,expires_at<=clock_timestamp() AS expired,
      GREATEST(0,EXTRACT(EPOCH FROM expires_at-clock_timestamp())*1000) AS remaining_ms
    FROM source_upload_grants WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3 FOR UPDATE`,
  grantKey(scope, grantId))).rows[0];
  // Another credential's grant is not disclosed; the space owner may revoke any.
  if (!row || (row.credential_id !== scope.credentialId && scope.principalId !== ownerPrincipalId))
    throw new AuthorityError('NOT_FOUND');
  return { ...row, deadline: sent + Number(row.remaining_ms) };
}
/**
 * A signal that aborts at a grant's deadline. Writes must not start once it
 * has aborted; the countdown is never restarted from a later reading.
 */
function writeWindow(deadline: number): { signal: AbortSignal; close: () => void } {
  const controller = new AbortController();
  const remaining = deadline - monotonicNow();
  if (remaining <= 0) { controller.abort(); return { signal: controller.signal, close: () => {} }; }
  const timer = setTimeout(() => controller.abort(), Math.floor(remaining));
  return { signal: controller.signal, close: () => clearTimeout(timer) };
}
const stream = (value: unknown): value is ReadableStream<Uint8Array> =>
  typeof value === 'object' && value !== null && !untrusted(value) && value instanceof ReadableStream;
function usable(grant: Record<string, unknown>): void {
  if (grant.revoked_at) throw new AuthorityError('FORBIDDEN', 'Upload grant revoked');
  if (grant.finalized_at) throw new AuthorityError('FORBIDDEN', 'Upload grant already finalized');
  if (grant.expired) throw new AuthorityError('FORBIDDEN', 'Upload grant expired');
}
async function lockAttempt(db: Db, key: Key): Promise<Record<string, unknown> | undefined> {
  return (await db.query(`SELECT state,staging_key,observed_sha256,observed_bytes,staging_removed_at FROM source_upload_attempts
    WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3 AND attempt_id=$4 FOR UPDATE`, key)).rows[0];
}
async function failAttempt(db: Db, key: Key, code: string): Promise<void> {
  await db.query(`UPDATE source_upload_attempts SET state='failed',failure_code=$5,updated_at=clock_timestamp()
    WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3 AND attempt_id=$4`, [...key, code]);
}
/**
 * Remove an attempt's staging blob, then record that the attempt holds no
 * bytes. A failed attempt that held a digest is recorded only once its
 * promotion window has closed (`settled`), by reconciliation. Removal
 * precedes the record, so a crash only repeats it. Reconciliation passes its
 * page's `until`, which bounds both steps.
 */
async function removeStaging(cell: SourceCell, key: Key, staging: string, settled = false, until?: number): Promise<void> {
  const deleted = () => cell.originals.delete(staging);
  await (until === undefined ? deleted() : within(until, deleted));
  await transact(cell.pool, db => db.query(`UPDATE source_upload_attempts
    SET staging_removed_at=clock_timestamp(),updated_at=clock_timestamp()
    WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3 AND attempt_id=$4 AND staging_removed_at IS NULL
      AND (state='committed' OR (state='failed' AND (observed_sha256 IS NULL OR $5::boolean)))`, [...key, settled]), until);
}
/**
 * Cleanup for an attempt that cannot commit now. With a code, a receiving or
 * verified attempt fails, and a one-shot text grant is revoked with it. Once
 * the attempt is durably failed, its original is removed, which also catches
 * a promotion that landed after a revocation removed it, and so is its
 * staging blob.
 */
async function abandon(cell: SourceCell, key: Key, code: string | null, revokeGrant = false): Promise<void> {
  const ended = await transact(cell.pool, async db => {
    const attempt = await lockAttempt(db, key);
    if (!attempt) return null;
    let state = attempt.state;
    if (code !== null && (state === 'receiving' || state === 'verified')) {
      await failAttempt(db, key, code);
      state = 'failed';
      if (revokeGrant) await db.query(`UPDATE source_upload_grants SET revoked_at=clock_timestamp()
        WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3 AND revoked_at IS NULL AND finalized_at IS NULL`, key.slice(0, 3));
    }
    if (state !== 'failed') return null;
    return { promoted: attempt.observed_sha256 !== null, staging: attempt.staging_removed_at ? null : String(attempt.staging_key) };
  });
  if (ended?.promoted) await removeOriginal(cell, key);
  if (ended?.staging) await removeStaging(cell, key, ended.staging);
}
/** The attempt failure code for a caller whose authority or grant ended mid-request. */
const refusalCode = (error: unknown) => isGrantExpired(error) ? 'grant_expired' :
  error instanceof AuthorityError ? `refused_${error.code.toLowerCase()}` : 'commit_failed';

/**
 * Sources and short-lived upload grants for one owning collection. Every call
 * is admitted for the caller's own grant on that collection, and its
 * transaction rechecks policy, lifecycle and credential before COMMIT.
 */
export class PostgresSources {
  constructor(private readonly spaces: PostgresSpaces, private readonly cells: ReadonlyMap<string, SourceCell>) {}

  private async admit(actor: VerifiedCredential, spaceId: string, collectionId: string, capability: Capability,
    also?: Capability): Promise<Admitted> {
    const admitted = await this.spaces.scope(actor, spaceId, collectionId, capability);
    const cell = this.cells.get(admitted.cellId);
    if (!cell) throw new AuthorityError('STALE_PLACEMENT');
    return { cell, ownerPrincipalId: admitted.ownerPrincipalId, scope: admitted.scope, capability, also };
  }

  private actorTx<T>(actor: VerifiedCredential, admitted: Admitted, fn: (db: Db) => Promise<T>): Promise<T> {
    return transact(admitted.cell.pool, async db => {
      // Direct calls, not iteration, so a later change to Array.prototype cannot skip a check.
      const fence = new AuthorityTransaction(db, admitted.scope, 1);
      const also = admitted.also ? new AuthorityTransaction(db, { ...admitted.scope, capability: admitted.also }, 1) : null;
      const checkScope = async () => { await fence.checkScope(); if (also) await also.checkScope(); };
      try {
        await checkScope();
        const result = await fn(db);
        await checkScope();
        // A grant matches when it holds any listed capability, so each one is checked on its own.
        await this.spaces.assertScopeCurrent(actor, admitted.ownerPrincipalId, admitted.scope, db,
          admitted.scope.collectionId, [admitted.capability]);
        if (admitted.also) await this.spaces.assertScopeCurrent(actor, admitted.ownerPrincipalId, admitted.scope, db,
          admitted.scope.collectionId, [admitted.also]);
        return result;
      } finally { fence.close(); also?.close(); }
    });
  }

  /** Read one live source in the collection. Another collection's source is NOT_FOUND. */
  async get(actor: VerifiedCredential, spaceId: string, collectionId: string, sourceId: string): Promise<SourceView> {
    return (await this.read(actor, spaceId, collectionId, sourceId)).source;
  }

  private async read(actor: VerifiedCredential, spaceId: string, collectionId: string, sourceId: string):
    Promise<{ admitted: Admitted; source: SourceView; objectKey: string | null }> {
    const admitted = await this.admit(actor, spaceId, collectionId, 'sources:read');
    return { admitted, ...await this.actorTx(actor, admitted, db => {
      if (!reference(sourceId)) throw new AuthorityError('NOT_FOUND');
      return readSourceKey(db, admitted.scope, sourceId, false);
    }) };
  }

  /**
   * Stream a source's original bytes, verified against the recorded digest;
   * null body when reference-only. Authorization is evaluated when the
   * response starts: the caller's authority and the source are checked again
   * once the object is open, but a body already streaming is not cut off.
   */
  async content(actor: VerifiedCredential, spaceId: string, collectionId: string, sourceId: string):
    Promise<{ source: SourceView; body: ReadableStream<Uint8Array> | null }> {
    const { admitted, source, objectKey } = await this.read(actor, spaceId, collectionId, sourceId);
    const { referenceOnly, sha256, byteSize } = source.original;
    if (referenceOnly || sha256 === null || byteSize === null) return { source, body: null };
    const stored = objectKey === null ? null : await admitted.cell.originals.get(objectKey);
    if (!stored) throw new AuthorityError('PROVIDER_UNAVAILABLE', 'Original bytes are missing', undefined, false);
    try {
      if (stored.bytes !== byteSize || (stored.sha256 !== null && stored.sha256 !== sha256))
        throw new AuthorityError('PROVIDER_UNAVAILABLE', 'Original bytes failed verification', undefined, false);
      await this.actorTx(actor, admitted, db => readSource(db, admitted.scope, sourceId, false));
    } catch (error) {
      await stored.body.cancel(error).catch(() => {});
      throw error;
    }
    return { source, body: verified(stored.body, sha256, byteSize) };
  }

  /** Store bounded UTF-8 text as a source's original. A retry with the same key replays. */
  async ingestText(actor: VerifiedCredential, spaceId: string, collectionId: string, request: unknown): Promise<SourceView> {
    const admitted = await this.admit(actor, spaceId, collectionId, 'sources:write');
    const scope = admitted.scope;
    const grantId = `upl_${randomUUID()}`;
    const attemptId = `att_${randomUUID()}`;
    let parsed: { wanted: Wanted; content: Buffer } | undefined;
    // A one-shot grant and a verified attempt record the intent before any
    // bytes are written; the staging key is never used for text.
    const replayed = await this.actorTx(actor, admitted, async db => {
      parsed = textRequest(request, scope);
      const { wanted, content } = parsed;
      const existing = await replay(db, scope, wanted);
      if (existing) return existing;
      await writable(db, scope);
      await capturedNotFuture(db, wanted.capturedAt);
      await insertGrant(db, scope, grantId, wanted.mimeType!, content.byteLength, wanted.sha256, sourceBounds.textGrantSeconds);
      await db.query(`INSERT INTO source_upload_attempts(space_id,collection_id,grant_id,attempt_id,staging_key,state,
          observed_sha256,observed_bytes,observed_mime_type) VALUES($1,$2,$3,$4,$5,'verified',$6,$7,$8)`,
      [...grantKey(scope, grantId), attemptId, stagingKey(spaceId, grantId, attemptId), wanted.sha256, content.byteLength,
        wanted.mimeType]);
      return null;
    });
    if (replayed) return replayed;
    const { wanted, content } = parsed!;
    try { return await this.complete(actor, admitted, grantId, () => ({ attemptId, wanted }), content); }
    catch (error) {
      if (!isDuplicateSource(error)) throw error;
      // A concurrent request with the same key committed first.
      return this.actorTx(actor, admitted, async db => (await replay(db, scope, wanted)) ?? Promise.reject(error));
    }
  }

  /** Record a source whose bytes were not fetched. The locator is never fetched. */
  async ingestReference(actor: VerifiedCredential, spaceId: string, collectionId: string, request: unknown): Promise<SourceView> {
    const admitted = await this.admit(actor, spaceId, collectionId, 'sources:write');
    const scope = admitted.scope;
    return this.actorTx(actor, admitted, async db => {
      const input = fields(request, ['idempotencyKey', 'locator', 'mimeType', 'capturedAt'], ['idempotencyKey', 'locator']);
      const wanted: Wanted = { sourceId: derivedSourceId(['reference', scope.credentialId, idempotencyKey(input.idempotencyKey)]),
        locator: optionalLocator(input.locator), capturedAt: optionalInstant(input.capturedAt), referenceOnly: true,
        sha256: null, mimeType: input.mimeType === undefined ? null : mimeEssence(input.mimeType) };
      const existing = await replay(db, scope, wanted);
      if (existing) return existing;
      await writable(db, scope);
      return insertSource(db, scope, wanted, null, null);
    });
  }

  /** Issue a short-lived grant to stream one original of a declared type and bound. */
  async createUpload(actor: VerifiedCredential, spaceId: string, collectionId: string, request: unknown): Promise<UploadGrantView> {
    const admitted = await this.admit(actor, spaceId, collectionId, 'sources:write');
    const scope = admitted.scope;
    return this.actorTx(actor, admitted, async db => {
      const input = fields(request, ['mimeType', 'maxBytes', 'sha256', 'expiresInSeconds'], ['mimeType', 'maxBytes']);
      const mimeType = mimeEssence(input.mimeType);
      const maxBytes = input.maxBytes;
      if (!isSafeInteger(maxBytes) || (maxBytes as number) < 1 || (maxBytes as number) > sourceBounds.uploadBytes)
        invalid('maxBytes is outside the upload bound');
      // A supplied field is never undefined, so only an absent lifetime takes the default; a supplied null is refused.
      const seconds = input.expiresInSeconds === undefined ? sourceBounds.grantSeconds : input.expiresInSeconds;
      if (!isSafeInteger(seconds) || (seconds as number) < 1 || (seconds as number) > sourceBounds.maxGrantSeconds)
        invalid('expiresInSeconds is outside the grant lifetime bound');
      const sha256 = optionalDigest(input.sha256);
      await writable(db, scope);
      return grantView(await insertGrant(db, scope, `upl_${randomUUID()}`, mimeType, maxBytes as number, sha256, seconds as number));
    });
  }

  /**
   * Stream one upload attempt into staging. The declared size, MIME type and
   * any digest must fit the grant; the body is hashed and counted as it
   * streams, text must be UTF-8, and the write stops at the grant's expiry.
   * A refused or interrupted body leaves a failed attempt and no bytes. A
   * grant takes a new attempt only once every earlier one has failed.
   */
  async upload(actor: VerifiedCredential, spaceId: string, collectionId: string, grantId: string,
    body: ReadableStream<Uint8Array>, declared: unknown): Promise<UploadAttemptView> {
    let consumed = false;
    try {
      const admitted = await this.admit(actor, spaceId, collectionId, 'sources:write');
      const scope = admitted.scope;
      const attemptId = `att_${randomUUID()}`;
      const key: Key = [spaceId, collectionId, grantId, attemptId];
      const staging = stagingKey(spaceId, grantId, attemptId);
      const grant = await this.actorTx(actor, admitted, async db => {
        if (!reference(grantId)) throw new AuthorityError('NOT_FOUND');
        if (!stream(body)) invalid();
        const input = fields(declared, ['bytes', 'mimeType', 'sha256'], ['bytes', 'mimeType']);
        if (!isSafeInteger(input.bytes) || (input.bytes as number) < 0) invalid('Upload size must be declared');
        const bytes = input.bytes as number;
        const mimeType = mimeEssence(input.mimeType);
        const claimed = optionalDigest(input.sha256);
        const row = await lockGrant(db, scope, grantId);
        usable(row);
        if (row.mime_type !== mimeType) invalid('Upload MIME type differs from its grant');
        if (bytes > Number(row.max_bytes)) invalid('Upload size exceeds its grant');
        if (claimed && row.expected_sha256 && claimed !== row.expected_sha256) invalid('Upload digest differs from its grant');
        // The grant row lock serializes attempts, so a grant stages at most one live attempt's bytes.
        const live = await db.query(`SELECT 1 FROM source_upload_attempts WHERE space_id=$1 AND collection_id=$2
          AND grant_id=$3 AND state IN ('receiving','verified') LIMIT 1`, grantKey(scope, grantId));
        if (live.rows.length) throw new AuthorityError('FORBIDDEN', 'Upload grant already has an attempt in progress or verified');
        await writable(db, scope);
        await db.query(`INSERT INTO source_upload_attempts(space_id,collection_id,grant_id,attempt_id,staging_key)
          VALUES($1,$2,$3,$4,$5)`, [...key, staging]);
        return { bytes, mimeType, sha256: claimed ?? (row.expected_sha256 as string | null) ?? undefined,
          deadline: Number(row.deadline) };
      });
      consumed = true;
      const { bytes, mimeType } = grant;
      const expiry = writeWindow(grant.deadline);
      let stored: { sha256: string; bytes: number };
      try {
        if (expiry.signal.aborted) {
          await body.cancel().catch(() => {});
          throw new BlobWriteError('deadline');
        }
        stored = await admitted.cell.originals.put(staging, startsWith(mimeType, 'text/') ? utf8Checked(body) : body,
          { bytes, sha256: grant.sha256, contentType: mimeType, signal: expiry.signal });
      } catch (error) {
        // A write refused at its deadline may still have landed, so the staging key is always deleted.
        const code = error instanceof BlobWriteError ? failureCodes[error.reason] : 'store_failed';
        await abandon(admitted.cell, key, code).catch(() => {});
        throw uploadFailure(error);
      } finally { expiry.close(); }
      // Verification needs the caller's authority to be current after the stream.
      let refused: string | null;
      try {
        refused = await this.actorTx(actor, admitted, async db => {
          const row = (await db.query(`SELECT revoked_at,finalized_at,expires_at<=clock_timestamp() AS expired
            FROM source_upload_grants WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3 FOR UPDATE`, key.slice(0, 3))).rows[0];
          const attempt = await lockAttempt(db, key);
          let problem: string | null = null;
          if (row?.revoked_at) problem = 'grant_revoked';
          else if (row?.finalized_at) problem = 'grant_finalized';
          else if (!row || row.expired) problem = 'grant_expired';
          else if (attempt?.state !== 'receiving') problem = 'superseded';
          if (problem) {
            if (attempt?.state === 'receiving') await failAttempt(db, key, problem);
            return problem;
          }
          // Expiry is checked again by the transition itself, after the lock waits above.
          const verifiedNow = await db.query(`UPDATE source_upload_attempts a SET state='verified',observed_sha256=$5,
              observed_bytes=$6,observed_mime_type=$7,updated_at=clock_timestamp()
            WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3 AND attempt_id=$4 AND EXISTS (SELECT 1
              FROM source_upload_grants g WHERE g.space_id=a.space_id AND g.collection_id=a.collection_id
                AND g.grant_id=a.grant_id AND g.expires_at>clock_timestamp())`, [...key, stored.sha256, stored.bytes, mimeType]);
          if (verifiedNow.rowCount === 1) return null;
          await failAttempt(db, key, 'grant_expired');
          return 'grant_expired';
        });
      } catch (error) {
        // The body is consumed, so no later call can verify this attempt, and the caller
        // never learned its ID: whatever failed, it is released so the grant takes a new one.
        const transient = !settlesNow(error);
        try { await abandon(admitted.cell, key, transient ? 'verify_failed' : refusalCode(error)); }
        catch {
          if (transient) throw new AuthorityError('PROVIDER_UNAVAILABLE',
            'Upload verification failed and its attempt could not be released; request a new upload grant', undefined, false);
        }
        if (error instanceof CommitOutcomeUnknownError)
          throw new AuthorityError('PROVIDER_UNAVAILABLE', 'Upload verification was not confirmed; its attempt was released, retry the upload',
            undefined, true);
        throw error;
      }
      if (refused) {
        await removeStaging(admitted.cell, key, staging).catch(() => {});
        throw new AuthorityError('FORBIDDEN', refused === 'grant_expired' ? 'Upload grant expired' :
          refused === 'grant_revoked' ? 'Upload grant revoked' : 'Upload grant no longer accepts this attempt');
      }
      return { grantId, attemptId, sha256: stored.sha256, bytes: stored.bytes, mimeType };
    } finally {
      if (!consumed && stream(body)) await body.cancel().catch(() => {});
    }
  }

  /** Commit a verified attempt as the grant's one source. Repeating the same finalize replays it. */
  async finalizeUpload(actor: VerifiedCredential, spaceId: string, collectionId: string, grantId: string,
    request: unknown): Promise<SourceView> {
    const admitted = await this.admit(actor, spaceId, collectionId, 'sources:write');
    return this.complete(actor, admitted, grantId, () => {
      const input = fields(request, ['attemptId', 'locator', 'capturedAt'], ['attemptId']);
      if (!reference(input.attemptId)) throw new AuthorityError('NOT_FOUND');
      return { attemptId: input.attemptId, wanted: { sourceId: derivedSourceId(['upload', grantId]),
        locator: optionalLocator(input.locator), capturedAt: optionalInstant(input.capturedAt), referenceOnly: false,
        sha256: null, mimeType: null } };
    }, null);
  }

  /**
   * Revoke an unfinalized grant. Its in-progress and verified attempts fail
   * at once; after that commits, the verified ones' originals and staging
   * bytes are removed; a still-streaming writer removes its own.
   * Reconciliation records the verified ones as settled after the grant ends.
   */
  async revokeUpload(actor: VerifiedCredential, spaceId: string, collectionId: string, grantId: string): Promise<UploadGrantView> {
    const admitted = await this.admit(actor, spaceId, collectionId, 'sources:write');
    const scope = admitted.scope;
    const { view, staged } = await this.actorTx(actor, admitted, async db => {
      if (!reference(grantId)) throw new AuthorityError('NOT_FOUND');
      const grant = await lockGrant(db, scope, grantId, admitted.ownerPrincipalId);
      if (grant.finalized_at) invalid('A finalized upload grant cannot be revoked');
      const attempts = grant.revoked_at ? [] : (await db.query(`SELECT attempt_id,state,staging_key,observed_sha256
        FROM source_upload_attempts WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3
          AND state IN ('receiving','verified') ORDER BY attempt_id FOR UPDATE`, grantKey(scope, grantId))).rows;
      const row = grant.revoked_at ? grant : (await db.query(`UPDATE source_upload_grants SET revoked_at=clock_timestamp()
        WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3 RETURNING *`, grantKey(scope, grantId))).rows[0];
      for (const attempt of attempts) await failAttempt(db, [spaceId, collectionId, grantId, attempt.attempt_id], 'grant_revoked');
      return { view: grantView(row), staged: attempts.filter(a => a.state === 'verified') };
    });
    // The failed attempts are durable now; reconciliation repeats whatever this misses.
    for (const attempt of staged) {
      const key: Key = [spaceId, collectionId, grantId, attempt.attempt_id];
      await removeOriginal(admitted.cell, key).catch(() => {});
      await removeStaging(admitted.cell, key, attempt.staging_key).catch(() => {});
    }
    return view;
  }

  /**
   * Extract a source's text with the parser for its MIME type as the next
   * extraction version. Extraction reads the source, so it needs
   * `sources:read` as well as `sources:write`. The original is read and
   * verified outside any transaction; nothing is written unless the parser
   * accepts all of it. The same parser and version replays its version.
   */
  async extract(actor: VerifiedCredential, spaceId: string, collectionId: string, sourceId: string): Promise<ExtractionView> {
    const admitted = await this.admit(actor, spaceId, collectionId, 'sources:write', 'sources:read');
    const scope = admitted.scope;
    const plan = await this.actorTx(actor, admitted, async (db): Promise<{ replay: ExtractionView } |
      { parser: TextParser; sha256: string; bytes: number; objectKey: string | null }> => {
      if (!reference(sourceId)) throw new AuthorityError('NOT_FOUND');
      const original = await lockExtractable(db, scope, sourceId);
      const parser = parserFor(original.mime_type as string | null);
      const existing = parser && await parsedVersion(db, scope, sourceId, parser.name, parser.version);
      if (existing) return { replay: extractionView(scope, sourceId, existing, Number(original.latest), true) };
      if (original.reference_only) invalid('A reference-only source has no bytes to extract');
      if (!parser) throw refusedExtraction(new ExtractionError('unsupported'));
      if (Number(original.byte_size) > extractionBounds.sourceBytes) throw refusedExtraction(new ExtractionError('size'));
      await writable(db, scope);
      return { parser, sha256: String(original.sha256), bytes: Number(original.byte_size), objectKey: original.object_key as string | null };
    });
    if ('replay' in plan) return plan.replay;
    const bytes = await originalBytes(admitted.cell.originals, plan.objectKey, plan.sha256, plan.bytes);
    let output: TextExtraction;
    try {
      output = plan.parser.parse(bytes);
      checkExtraction(output, bytes.byteLength);
    } catch (error) { throw refusedExtraction(error); }
    return this.actorTx(actor, admitted, async db => {
      const original = await lockExtractable(db, scope, sourceId);
      const latest = Number(original.latest);
      // A concurrent extraction with the same parser committed first.
      const existing = await parsedVersion(db, scope, sourceId, plan.parser.name, plan.parser.version);
      if (existing) return extractionView(scope, sourceId, existing, latest, true);
      await writable(db, scope);
      const row = await insertExtraction(db, scope, sourceId, latest + 1, plan.sha256, plan.parser.name, plan.parser.version,
        output);
      return extractionView(scope, sourceId, row, latest + 1, false);
    });
  }

  /**
   * Record a corrected extraction as the version after `baseVersion`, which
   * must be the latest; earlier versions stay as they are. The correction is
   * checked against the same contract as parser output. Repeating it with
   * the same credential, content and offsets replays it; any other version
   * after the base is a REVISION_CONFLICT.
   */
  async correctExtraction(actor: VerifiedCredential, spaceId: string, collectionId: string, sourceId: string,
    request: unknown): Promise<ExtractionView> {
    const admitted = await this.admit(actor, spaceId, collectionId, 'sources:write', 'sources:read');
    const scope = admitted.scope;
    return this.actorTx(actor, admitted, async db => {
      if (!reference(sourceId)) throw new AuthorityError('NOT_FOUND');
      const { baseVersion, output } = correctionRequest(request);
      const original = await lockExtractable(db, scope, sourceId);
      const latest = Number(original.latest);
      if (baseVersion > latest) throw new AuthorityError('NOT_FOUND');
      try { checkExtraction(output, Number(original.byte_size)); } catch (error) { throw refusedExtraction(error); }
      const offsets = offsetsJson(output.sourceOffsets);
      if (baseVersion < latest) {
        const next = (await db.query(`SELECT ${extractionColumns},credential_id,source_offsets=$5::jsonb AS same_offsets
          FROM extraction_versions WHERE space_id=$1 AND collection_id=$2 AND source_id=$3 AND version=$4`,
        [scope.spaceId, scope.collectionId, sourceId, baseVersion + 1, offsets])).rows[0];
        if (next?.parser === correctionParser.name && next.parser_version === correctionParser.version &&
          next.credential_id === scope.credentialId && next.content === output.content && next.same_offsets === true)
          return extractionView(scope, sourceId, next, latest, true);
        throw new AuthorityError('REVISION_CONFLICT', 'A later extraction version exists', latest);
      }
      await writable(db, scope);
      const row = await insertExtraction(db, scope, sourceId, latest + 1, String(original.sha256), correctionParser.name,
        correctionParser.version, output);
      return extractionView(scope, sourceId, row, latest + 1, false);
    });
  }

  /** Read one extraction version of a live source in the collection, the latest when `version` is omitted. */
  async extraction(actor: VerifiedCredential, spaceId: string, collectionId: string, sourceId: string,
    version?: number): Promise<ExtractionView> {
    const admitted = await this.admit(actor, spaceId, collectionId, 'sources:read');
    const scope = admitted.scope;
    return this.actorTx(actor, admitted, async db => {
      if (!reference(sourceId)) throw new AuthorityError('NOT_FOUND');
      if (version !== undefined && (!isSafeInteger(version) || version < 1)) invalid('version must be a positive integer');
      await readSource(db, scope, sourceId, false);
      const row = (await db.query(`WITH latest AS (SELECT max(version) AS latest FROM extraction_versions
          WHERE space_id=$1 AND collection_id=$2 AND source_id=$3)
        SELECT ${extractionColumns},latest FROM extraction_versions,latest
        WHERE space_id=$1 AND collection_id=$2 AND source_id=$3 AND version=COALESCE($4::bigint,latest)`,
      [scope.spaceId, scope.collectionId, sourceId, version ?? null])).rows[0];
      if (!row) throw new AuthorityError('NOT_FOUND');
      return extractionView(scope, sourceId, row, Number(row.latest), false);
    });
  }

  /**
   * Delete a live source: tombstone it, with every incident `detach` link, a
   * deletion event and its projection invalidation, in one transaction. A
   * live `restrict` link on it is `LINK_RESTRICTED` and changes nothing.
   * Needs `sources:write` and `sources:read`. Claims citing the source are
   * not changed. After the commit the original's bytes are removed from the
   * blob store; `erasure` reports what remains. Deleting a deleted source
   * replays its deletion.
   */
  async delete(actor: VerifiedCredential, spaceId: string, collectionId: string, sourceId: string): Promise<SourceDeletion> {
    const admitted = await this.admit(actor, spaceId, collectionId, 'sources:write', 'sources:read');
    const scope = admitted.scope;
    let outcome: { deletedAt: string; replayed: boolean; stored: boolean };
    try {
      outcome = await this.actorTx(actor, admitted, async db => {
        if (!reference(sourceId)) throw new AuthorityError('NOT_FOUND');
        const ids = [scope.spaceId, scope.collectionId, sourceId];
        // Extraction's lock, so no version commits after the source is deleted.
        await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
          [lockKey(['stateplane:extraction', scope.spaceId, scope.collectionId, sourceId])]);
        const row = (await db.query(`SELECT e.tombstone,o.object_key,
            (SELECT v.committed_at FROM evidence_events v WHERE v.space_id=e.space_id AND v.collection_id=e.collection_id
              AND v.kind='source' AND v.entity_id=e.entity_id AND v.operation='delete') AS deleted_at
          FROM entity_refs e JOIN original_objects o ON o.space_id=e.space_id AND o.collection_id=e.collection_id
            AND o.source_id=e.entity_id
          WHERE e.space_id=$1 AND e.collection_id=$2 AND e.kind='source' AND e.entity_id=$3`, ids)).rows[0];
        if (!row || (row.tombstone && !row.deleted_at)) throw new AuthorityError('NOT_FOUND');
        let deletedAt = iso(row.deleted_at);
        if (!row.tombstone) {
          await writable(db, scope);
          // Migration 044's guards refuse a restrict link, detach the rest and queue the original's erasure.
          await db.query(`UPDATE entity_refs SET tombstone=true WHERE space_id=$1 AND collection_id=$2 AND kind='source'
            AND entity_id=$3 AND NOT tombstone`, ids);
          deletedAt = await evidenceEvent(db, scope, 'source', sourceId, 1, 'delete');
        }
        return { deletedAt: deletedAt!, replayed: row.tombstone === true, stored: row.object_key !== null };
      });
    } catch (error) { throw evidenceRefusal(error); }
    // Bytes are removed only once the deletion committed, so a refused COMMIT never starts a removal.
    const until = monotonicNow() + CLEANUP_CALL_MS;
    const removed = outcome.stored && await eraseOriginal(admitted.cell, [scope.spaceId, scope.collectionId, sourceId], until,
      until + CLEANUP_CALL_MS, sourceBounds.reconcileGraceSeconds).catch(() => false);
    return { sourceId, collectionId: scope.collectionId, deletedAt: outcome.deletedAt, replayed: outcome.replayed,
      erasure: { originalBytes: !outcome.stored ? 'none' : removed ? 'removed' : 'pending', metadata: 'retained',
        backups: 'retained' } };
  }

  /**
   * Promote a verified attempt's bytes to its original key, then commit the
   * source metadata. Bytes are always verified and present before the
   * metadata commits, which finalizes the grant only if it has not expired;
   * no store call runs while it holds locks. A refusal by the first
   * transaction leaves the attempt verified until reconciliation; a later
   * deterministic failure abandons it at once; a transient one leaves it
   * verified for retry until reconciliation. The request is parsed only after the first
   * transaction authorizes it.
   */
  private async complete(actor: VerifiedCredential, admitted: Admitted, grantId: string,
    prepare: () => { attemptId: string; wanted: Wanted }, content: Uint8Array | null): Promise<SourceView> {
    const scope = admitted.scope;
    let prepared: { key: Key; wanted: Wanted } | undefined;
    const request = () => {
      if (prepared) return prepared;
      if (!reference(grantId)) throw new AuthorityError('NOT_FOUND');
      const { attemptId, wanted } = prepare();
      prepared = { key: [scope.spaceId, scope.collectionId, grantId, attemptId], wanted };
      return prepared;
    };
    const check = async (db: Db): Promise<{ replay: SourceView } |
      { attempt: Record<string, unknown>; mimeType: string; deadline: number }> => {
      const { key, wanted } = request();
      const grant = await lockGrant(db, scope, grantId);
      if (grant.finalized_at) {
        const committed = (await db.query(`SELECT 1 FROM source_upload_attempts WHERE space_id=$1 AND collection_id=$2
          AND grant_id=$3 AND attempt_id=$4 AND state='committed'`, key)).rows.length === 1;
        const source = committed && grant.source_id === wanted.sourceId ? await readSource(db, scope, wanted.sourceId, true) : null;
        const capture = source && (await db.query(`SELECT CASE WHEN $4::timestamptz IS NULL THEN captured_at=observed_at
            ELSE captured_at=$4::timestamptz END AS same
          FROM original_objects WHERE space_id=$1 AND collection_id=$2 AND source_id=$3`,
        [scope.spaceId, scope.collectionId, wanted.sourceId, wanted.capturedAt])).rows[0]?.same === true;
        if (!source || source.locator !== wanted.locator || !capture) throw new AuthorityError('IDEMPOTENCY_MISMATCH');
        return { replay: source };
      }
      usable(grant);
      const attempt = await lockAttempt(db, key);
      if (!attempt) throw new AuthorityError('NOT_FOUND');
      if (attempt.state !== 'verified') invalid('Upload attempt is not verified');
      await writable(db, scope);
      await capturedNotFuture(db, wanted.capturedAt);
      return { attempt, mimeType: String(grant.mime_type), deadline: Number(grant.deadline) };
    };
    const first = await this.actorTx(actor, admitted, check);
    if ('replay' in first) return first.replay;
    const { key, wanted } = request();
    const sha256 = String(first.attempt.observed_sha256);
    const bytes = Number(first.attempt.observed_bytes);
    const staging = String(first.attempt.staging_key);
    const objectKey = attemptOriginal(key);
    const expiry = writeWindow(first.deadline);
    try {
      try {
        await ensureOriginal(admitted.cell.originals, objectKey, sha256, bytes, first.mimeType, content ?? staging, expiry.signal);
        // Checked before the metadata transaction, so no lock waits on the store. Only a
        // removal deletes this key, and only after the attempt's failure commits, which is
        // final: the commit below finds the attempt verified only if no removal ever started.
        const present = await beforeAbort(admitted.cell.originals.head(objectKey), expiry.signal);
        if (present?.bytes !== bytes || present.sha256 !== sha256)
          throw new AuthorityError('PROVIDER_UNAVAILABLE', 'Original bytes are not present; retry the request', undefined, true);
      } finally { expiry.close(); }
      const committed = await this.actorTx(actor, admitted, async db => {
        const current = await check(db);
        if ('replay' in current) return current;
        if (await sourceExists(db, scope.spaceId, wanted.sourceId)) throw duplicateSource();
        const source = await insertSource(db, scope, { ...wanted, sha256, mimeType: current.mimeType }, bytes, objectKey);
        await db.query(`UPDATE source_upload_attempts SET state='committed',updated_at=clock_timestamp()${content ?
          ',staging_removed_at=clock_timestamp()' : ''}
          WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3 AND attempt_id=$4`, key);
        // Expiry is checked again by the transition itself, after the lock waits above.
        const finalized = await db.query(`UPDATE source_upload_grants SET finalized_at=clock_timestamp(),source_id=$4
          WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3 AND expires_at>clock_timestamp()`,
        [...key.slice(0, 3), wanted.sourceId]);
        if (finalized.rowCount !== 1) throw new AuthorityError('FORBIDDEN', 'Upload grant expired');
        return { source };
      });
      if ('replay' in committed) {
        // A concurrent finalize of this attempt committed first.
        return committed.replay;
      }
      if (!content) await removeStaging(admitted.cell, key, staging).catch(() => {});
      return committed.source;
    } catch (error) {
      // After any failure that leaves the attempt failed, remove its original:
      // a revocation may have removed it while this promotion was still writing it.
      await abandon(admitted.cell, key, settlesNow(error) ? 'commit_failed' : null, content !== null).catch(() => {});
      throw promotionFailure(error);
    }
  }
}

/** Validate a text ingestion after its transaction has authorized the caller. */
function textRequest(request: unknown, scope: AuthorityScope): { wanted: Wanted; content: Buffer } {
  const input = fields(request, ['idempotencyKey', 'text', 'mimeType', 'locator', 'capturedAt'], ['idempotencyKey', 'text']);
  const key = idempotencyKey(input.idempotencyKey);
  if (typeof input.text !== 'string') invalid('Text must be well-formed Unicode');
  // UTF-8 needs at least one byte per UTF-16 code unit, so a longer string is refused before it is encoded.
  if (input.text.length > sourceBounds.textBytes) invalid('Text size is outside the ingestion bound');
  if (!scalarString(input.text, true)) invalid('Text must be well-formed Unicode');
  const content = Buffer.from(input.text, 'utf8');
  if (content.byteLength < 1 || content.byteLength > sourceBounds.textBytes) invalid('Text size is outside the ingestion bound');
  const mimeType = input.mimeType === undefined ? 'text/plain' : mimeEssence(input.mimeType);
  if (!startsWith(mimeType, 'text/')) invalid('Text ingestion requires a text/* MIME type');
  return { content, wanted: { sourceId: derivedSourceId(['text', scope.credentialId, key]), locator: optionalLocator(input.locator),
    capturedAt: optionalInstant(input.capturedAt), referenceOnly: false, sha256: digest(content), mimeType } };
}

/** A correction records this parser name and contract version; `stateplane.` names are reserved for built-in parsers. */
const correctionParser = Object.freeze({ name: 'stateplane.correction', version: '1' });
/** An extraction's read of its original ends after this long; docs/evidence-storage.md records the bound. */
const EXTRACT_READ_MS = 10_000;
const segmentKeys = ['start', 'end', 'sourceStart', 'sourceEnd'] as const;
const extractionFailures: Record<ExtractionError['reason'], string> = {
  unsupported: 'Source MIME type is not supported for extraction', size: 'Source exceeds the extraction size bound',
  encoding: 'Source is not well-formed UTF-8', content: 'Extraction content is not storable text within its bound',
  offsets: 'Extraction source offsets are invalid'
};
const refusedExtraction = (error: unknown) => error instanceof ExtractionError ?
  new AuthorityError('INVALID_ARGUMENT', extractionFailures[error.reason], undefined, false) : error;
const extractionColumns = 'version,previous_version,source_sha256,parser,parser_version,content,source_offsets,created_at';
function extractionView(scope: AuthorityScope, sourceId: string, row: Record<string, unknown>, latest: number,
  replayed: boolean): ExtractionView {
  return { sourceId, collectionId: scope.collectionId, version: Number(row.version), latestVersion: latest,
    previousVersion: row.previous_version === null ? null : Number(row.previous_version), sourceSha256: String(row.source_sha256),
    parser: String(row.parser), parserVersion: String(row.parser_version), content: String(row.content),
    sourceOffsets: (row.source_offsets as ExtractionSegment[]).map(segment => ({ start: Number(segment.start),
      end: Number(segment.end), sourceStart: Number(segment.sourceStart), sourceEnd: Number(segment.sourceEnd) })),
    createdAt: iso(row.created_at)!, replayed };
}
/** Segments as JSON with a fixed key order, read by own index; every value is a checked safe integer. */
function offsetsJson(segments: readonly ExtractionSegment[]): string {
  let text = '[';
  for (let i = 0; i < segments.length; i++) {
    const { start, end, sourceStart, sourceEnd } = Object.getOwnPropertyDescriptor(segments, i)!.value as ExtractionSegment;
    text += `${i ? ',' : ''}{"start":${start},"end":${end},"sourceStart":${sourceStart},"sourceEnd":${sourceEnd}}`;
  }
  return `${text}]`;
}
/**
 * Serialize extraction writers on one source, then read its live original and
 * latest version. Source deletion (STA-36) must take the same lock before it
 * tombstones the source, so no version commits after its source's deletion.
 */
async function lockExtractable(db: Db, scope: AuthorityScope, sourceId: string): Promise<Record<string, unknown>> {
  const ids = [scope.spaceId, scope.collectionId, sourceId];
  await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
    [lockKey(['stateplane:extraction', scope.spaceId, scope.collectionId, sourceId])]);
  const row = (await db.query(`SELECT o.reference_only,o.sha256,o.byte_size,o.mime_type,o.object_key,e.tombstone,
      COALESCE((SELECT max(v.version) FROM extraction_versions v WHERE v.space_id=o.space_id AND v.collection_id=o.collection_id
        AND v.source_id=o.source_id),0) AS latest
    FROM original_objects o JOIN entity_refs e ON e.space_id=o.space_id AND e.collection_id=o.collection_id
      AND e.kind='source' AND e.entity_id=o.source_id
    WHERE o.space_id=$1 AND o.collection_id=$2 AND o.source_id=$3`, ids)).rows[0];
  if (!row || row.tombstone) throw new AuthorityError('NOT_FOUND');
  return row;
}
/** The first version a parser produced from this source, if any. */
async function parsedVersion(db: Db, scope: AuthorityScope, sourceId: string, parser: string, version: string):
  Promise<Record<string, unknown> | undefined> {
  return (await db.query(`SELECT ${extractionColumns} FROM extraction_versions WHERE space_id=$1 AND collection_id=$2
    AND source_id=$3 AND parser=$4 AND parser_version=$5 ORDER BY version LIMIT 1`,
  [scope.spaceId, scope.collectionId, sourceId, parser, version])).rows[0];
}
async function insertExtraction(db: Db, scope: AuthorityScope, sourceId: string, version: number, sha256: string,
  parser: string, parserVersion: string, output: TextExtraction): Promise<Record<string, unknown>> {
  return (await db.query(`INSERT INTO extraction_versions(space_id,collection_id,source_id,version,source_sha256,parser,
      parser_version,content,source_offsets,credential_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10)
    RETURNING ${extractionColumns}`, [scope.spaceId, scope.collectionId, sourceId, version, sha256, parser, parserVersion,
    output.content, offsetsJson(output.sourceOffsets), scope.credentialId])).rows[0];
}
/**
 * The whole original, verified against its recorded size and digest and read
 * within `EXTRACT_READ_MS`. On any failure the store's body is cancelled.
 */
async function originalBytes(blobs: BlobStore, objectKey: string | null, sha256: string, bytes: number): Promise<Uint8Array> {
  const window = writeWindow(monotonicNow() + EXTRACT_READ_MS);
  try {
    const stored = objectKey === null ? null : await beforeAbort(blobs.get(objectKey), window.signal,
      late => void late?.body.cancel().catch(() => {}));
    if (!stored) throw new AuthorityError('PROVIDER_UNAVAILABLE', 'Original bytes are missing', undefined, false);
    if (stored.bytes !== bytes || (stored.sha256 !== null && stored.sha256 !== sha256)) {
      // Not awaited: a store whose cancel never settles must not hold the refusal past the read bound.
      void stored.body.cancel().catch(() => {});
      throw new AuthorityError('PROVIDER_UNAVAILABLE', 'Original bytes failed verification', undefined, false);
    }
    // The verified stream errors before more than `bytes` arrive, so the buffer never overflows.
    const reader = verified(stored.body, sha256, bytes).getReader();
    const content = new Uint8Array(bytes);
    let at = 0;
    try {
      for (;;) {
        const { done, value } = await beforeAbort(reader.read(), window.signal);
        if (done) return content;
        content.set(value, at);
        at += value.byteLength;
      }
    } catch (error) {
      void reader.cancel(error).catch(() => {});
      throw error;
    }
  } catch (error) {
    if (error instanceof AuthorityError) throw error;
    throw new AuthorityError('PROVIDER_UNAVAILABLE', error instanceof BlobWriteError ?
      'Reading original bytes timed out; retry the request' : 'Reading original bytes failed; retry the request', undefined, true);
  } finally { window.close(); }
}
/**
 * Validate a correction after its transaction has authorized the caller. The
 * offsets must be a plain array, read by own index, of plain segment objects;
 * their ranges are checked against the content and the original afterwards.
 */
function correctionRequest(request: unknown): { baseVersion: number; output: TextExtraction } {
  const input = fields(request, ['baseVersion', 'content', 'sourceOffsets'], ['baseVersion', 'content', 'sourceOffsets']);
  if (!isSafeInteger(input.baseVersion) || (input.baseVersion as number) < 1) invalid('baseVersion must be a positive integer');
  if (typeof input.content !== 'string') invalid('Extraction content must be text');
  const list = input.sourceOffsets;
  if (!list || typeof list !== 'object' || untrusted(list) || !Array.isArray(list) || Object.getPrototypeOf(list) !== Array.prototype)
    invalid('sourceOffsets must be an array');
  const length = Object.getOwnPropertyDescriptor(list, 'length')!.value as number;
  if (length > extractionBounds.segments) throw refusedExtraction(new ExtractionError('offsets'));
  // Every index is checked below, so a count of exactly `length` indices plus `length` admits no other member.
  if (Reflect.ownKeys(list).length !== length + 1) invalid('sourceOffsets must be a plain array');
  const sourceOffsets: ExtractionSegment[] = [];
  for (let i = 0; i < length; i++) {
    const item = Object.getOwnPropertyDescriptor(list, i);
    if (!item?.enumerable || !Object.hasOwn(item, 'value')) invalid('sourceOffsets must be a plain array');
    const segment = fields(item.value, segmentKeys, segmentKeys);
    for (let k = 0; k < segmentKeys.length; k++) if (!isSafeInteger(segment[segmentKeys[k]])) invalid('Extraction source offsets are invalid');
    Object.defineProperty(sourceOffsets, i, { value: { start: segment.start, end: segment.end, sourceStart: segment.sourceStart,
      sourceEnd: segment.sourceEnd }, writable: true, enumerable: true, configurable: true });
  }
  return { baseVersion: input.baseVersion as number, output: { content: input.content, sourceOffsets } };
}

// Tagged with a symbol rather than subclassed; callers see a plain AuthorityError.
const duplicate = Symbol('duplicate source');
const duplicateSource = () => Object.assign(new AuthorityError('IDEMPOTENCY_MISMATCH',
  'A source with this identity already exists', undefined, false), { [duplicate]: true });
const isDuplicateSource = (error: unknown) => (error as { [duplicate]?: unknown } | null)?.[duplicate] === true;
const expired = Symbol('grant expired at commit');
const grantExpired = () => Object.assign(new AuthorityError('FORBIDDEN', 'Upload grant expired'), { [expired]: true });
const isGrantExpired = (error: unknown) => (error as { [expired]?: unknown } | null)?.[expired] === true;
/** Serialize on the source identity, which a retry in another collection would share. */
async function sourceExists(db: Db, spaceId: string, sourceId: string): Promise<boolean> {
  await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', [lockKey(['stateplane:source', spaceId, sourceId])]);
  return (await db.query('SELECT 1 FROM sources WHERE space_id=$1 AND source_id=$2', [spaceId, sourceId])).rows.length > 0;
}

/**
 * Attempts of a source's grant, and keys the sweep found, that one removal takes; more remain for the next one. Each
 * page is ranked before it is cut: keys never deferred first (staging keys by key, found keys in the order found),
 * then deferred keys in the order they were deferred, so keys that keep failing cannot fill every page.
 */
const ERASE_ATTEMPTS = 20;
const ERASE_FOUND = 40;
/**
 * A source erasure's state, `$1` the grace in seconds: read with its due page,
 * so a removal starts its store calls with no read of its own, and whether a
 * space erasure is due too, so `erase` knows whether the spaces need their
 * windows this call.
 */
const ERASURE_STATE = `SELECT x.space_id,x.collection_id,x.source_id,x.observed::text AS observed,x.removed_at IS NOT NULL AS removed,
    x.removal_observed IS NOT DISTINCT FROM x.observed AS original_removed,
    ARRAY(SELECT f.k FROM unnest(x.found_keys) WITH ORDINALITY AS f(k,n)
      ORDER BY array_position(x.deferred_keys,f.k) NULLS FIRST,f.n LIMIT ${ERASE_FOUND}) AS found,
    x.deferred_keys AS deferred,EXISTS (SELECT 1 FROM space_erasures s WHERE s.originals_removed_at IS NULL
      AND s.next_attempt_at<=clock_timestamp()) AS spaces_due,
    clock_timestamp()>=x.writers_end_at+make_interval(secs=>$1) AS settled,o.object_key,
    ARRAY(SELECT a.staging_key FROM source_upload_attempts a JOIN source_upload_grants g USING (space_id,collection_id,grant_id)
      WHERE g.space_id=x.space_id AND g.collection_id=x.collection_id AND g.source_id=x.source_id
        AND a.staging_removed_at IS NULL
      ORDER BY array_position(x.deferred_keys,a.staging_key) NULLS FIRST,a.staging_key LIMIT ${ERASE_ATTEMPTS}) AS staged
  FROM original_erasures x JOIN original_objects o USING (space_id,collection_id,source_id)`;
type ErasureState = Record<string, unknown>;
/**
 * Remove a deleted source's bytes: its original, every key its grant's
 * attempts wrote that the attempt ledger does not record removed (a staging
 * copy whose cleanup failed, another attempt's promoted copy), and the keys
 * the sweep found. Its tombstone is final and the grant's attempts ended, so
 * only a write the grant started before it ended can still land. A removal
 * that started after that, plus the grace, is settled. Each key is deleted
 * once per removal, and a settled removal records each confirmed delete as it
 * lands, so a removal the budget cuts short keeps its progress and the next
 * one resumes: an attempt is recorded removed (failed first if it never
 * ended) once its staging copy is gone, its promoted copy, unless it is the
 * original, joining `found_keys` in the same transaction; a found key leaves
 * `found_keys`; and the original's removal is recorded as `removal_observed`.
 * A found key and the original are recorded only against the sweep's finding
 * count (`observed`) read before their delete, so a key the sweep finds
 * meanwhile is removed again. Completion needs the original removed at the
 * current count, and no found key or attempt left. An unsettled removal
 * records nothing and schedules the next one for when its writers have ended.
 * A copy the store confirms even later is found by the sweep, which reopens
 * the erasure. Keys are isolated: a delete that fails or is cut short does not
 * end the removal, the other keys still get their store calls, and a settled
 * removal records the key at the end of `deferred_keys`, so later removals
 * select and try it after every key never deferred, and it cannot hold the
 * head of a page; the statement that records a key removed drops it from
 * `deferred_keys` too, so the list holds only keys still left. Behind `k` keys
 * that reject, a healthy key is tried within `ceil(k / page) + 1` settled
 * removals (a page is 40 found keys or 20 attempts); behind `k` keys that
 * stall or are cut, within `k + 1`, since each such removal defers at least
 * the key that ended it. A failure is still thrown once
 * the other keys were tried; a key cut by `storeUntil` is unfinished. `state`
 * is the erasure as its due page read it, or else read here. Store calls end
 * by `storeUntil`, transactions by `recordUntil`.
 * Returns whether the erasure is recorded complete.
 */
async function eraseOriginal(cell: SourceCell, ids: readonly string[], storeUntil: number, recordUntil: number,
  graceSeconds: number, read?: ErasureState): Promise<boolean> {
  const params = [ids[0], ids[1], ids[2]];
  const record = (sql: string, values: unknown[]) => transact(cell.pool, db => db.query(sql, values), recordUntil);
  const state = read ?? (await record(`${ERASURE_STATE} WHERE x.space_id=$2 AND x.collection_id=$3 AND x.source_id=$4`,
    [graceSeconds, ...params])).rows[0];
  if (!state) return false;
  if (state.removed === true) return true;
  const settled = state.settled === true;
  const observed = String(state.observed);
  const original = String(state.object_key);
  // Each key is deleted once: the committing attempt's promoted key is the original, and the sweep may find either.
  const deleted = new Set<string>();
  // An original already removed at the current count needs no delete; its removal stands until the sweep finds a key.
  if (settled && state.original_removed === true) deleted.add(original);
  // A fenced record that finds the count advanced stops the removal: the sweep found a key, so it starts over.
  let current = true;
  const fenced = async (sql: string, values: unknown[]) => {
    if (settled && current && (await record(sql, values)).rowCount !== 1) current = false;
  };
  const failures: unknown[] = [];
  const missed = new Set<string>();
  let cut = false;
  // Whether the key is gone. A failed or cut delete is not retried in this removal and moves behind every other key.
  const remove = async (key: string): Promise<boolean> => {
    if (deleted.has(key)) return true;
    if (missed.has(key)) return false;
    if (monotonicNow() >= storeUntil) { cut = true; return false; }
    try { await within(storeUntil, () => cell.originals.delete(key)); }
    catch (error) {
      missed.add(key);
      if (error instanceof CleanupTimeout && error.atBudget) cut = true; else failures.push(error);
      if (settled && current) await record(`UPDATE original_erasures SET deferred_keys=array_append(array_remove(deferred_keys,$4),$4)
        WHERE space_id=$1 AND collection_id=$2 AND source_id=$3 AND removed_at IS NULL`, [...params, key]);
      return false;
    }
    deleted.add(key);
    return true;
  };
  const found = [...state.found as string[]];
  // Keys whose last delete failed or was cut go last, in the order they moved there.
  const deferred = (state.deferred as string[] | null ?? []).map(String);
  const removeFound = (key: string) => async () => {
    if (await remove(key)) await fenced(`UPDATE original_erasures SET found_keys=array_remove(found_keys,$5),
      deferred_keys=array_remove(deferred_keys,$5) WHERE space_id=$1
      AND collection_id=$2 AND source_id=$3 AND removed_at IS NULL AND observed=$4::bigint AND $5=ANY(found_keys)`, [...params, observed, key]);
  };
  type Unit = { key: string; run: () => Promise<void> };
  // The keys in the order they are tried; a promoted copy recorded as found during this removal joins the end.
  const queue: Unit[] = [];
  const units: Unit[] = [{ key: original, run: async () => {
    if (await remove(original) && state.original_removed !== true) await fenced(`UPDATE original_erasures SET removal_observed=$4::bigint,
        deferred_keys=array_remove(deferred_keys,$5)
      WHERE space_id=$1 AND collection_id=$2 AND source_id=$3 AND removed_at IS NULL AND observed=$4::bigint
        AND removal_observed IS DISTINCT FROM $4::bigint`, [...params, observed, original]);
  } }];
  for (const value of state.staged as string[]) {
    const staging = String(value);
    // The attempt's promoted copy: its key differs from the staging key only in the prefix.
    const promoted = startsWith(staging, 'staging/') ? `originals/${staging.slice('staging/'.length)}` : original;
    units.push({ key: staging, run: async () => {
      if (!await remove(staging)) return;
      if (!settled) { await remove(promoted); return; }
      // Its grant ended, so an attempt that never ended writes nothing more; it fails as reconciliation would fail it.
      // Its promoted copy is then a found key, so each of its two keys is recorded as its own delete lands.
      await transact(cell.pool, async db => {
        await db.query(`UPDATE source_upload_attempts SET state=CASE WHEN state IN ('receiving','verified') THEN 'failed'
            ELSE state END,failure_code=CASE WHEN state IN ('receiving','verified') THEN 'abandoned' ELSE failure_code END,
            staging_removed_at=clock_timestamp(),updated_at=clock_timestamp()
          WHERE space_id=$1 AND collection_id=$2 AND staging_key=$3 AND staging_removed_at IS NULL`, [ids[0], ids[1], staging]);
        if (promoted !== original || deferred.includes(staging)) await db.query(`UPDATE original_erasures
            SET found_keys=CASE WHEN $4::text IS NULL OR $4=ANY(found_keys) THEN found_keys ELSE array_append(found_keys,$4) END,
              deferred_keys=array_remove(deferred_keys,$5)
          WHERE space_id=$1 AND collection_id=$2 AND source_id=$3 AND removed_at IS NULL`,
        [...params, promoted !== original ? promoted : null, staging]);
      }, recordUntil);
      if (promoted !== original && !found.includes(promoted)) { found.push(promoted); queue.push({ key: promoted, run: removeFound(promoted) }); }
    } });
  }
  for (const key of found) units.push({ key: String(key), run: removeFound(String(key)) });
  // The pages arrive ranked; this orders the original and the two pages together by the same rule.
  const rank = (key: string) => deferred.indexOf(key);
  queue.push(...units.filter(unit => rank(unit.key) < 0),
    ...units.filter(unit => rank(unit.key) >= 0).sort((x, y) => rank(x.key) - rank(y.key)));
  try { for (let i = 0; i < queue.length && current && !cut; i++) await queue[i].run(); }
  catch (error) {
    // A record that fails after a key's failure is reported with it; one cut by `recordUntil` is unfinished.
    if (!failures.length) throw error;
    if (!(error instanceof CleanupTimeout && error.atBudget)) failures.push(error);
  }
  if (failures.length) throw failures.length === 1 ? failures[0] : new AggregateError(failures, 'Some of a deleted source\'s bytes were not erased');
  if (settled && current && !cut && (await record(`UPDATE original_erasures SET removed_at=clock_timestamp(),deferred_keys='{}'
    WHERE space_id=$1 AND collection_id=$2 AND source_id=$3 AND removed_at IS NULL AND observed=$4::bigint
      AND removal_observed=observed AND cardinality(found_keys)=0
      AND NOT EXISTS (SELECT 1 FROM source_upload_attempts a JOIN source_upload_grants g USING (space_id,collection_id,grant_id)
        WHERE g.space_id=$1 AND g.collection_id=$2 AND g.source_id=$3 AND a.staging_removed_at IS NULL)`, [...params, observed])).rowCount === 1) return true;
  // Unsettled: due once its writers ended. Keys left over, cut short, or a key found meanwhile: due now.
  await record(`UPDATE original_erasures SET next_attempt_at=CASE WHEN $4 THEN clock_timestamp()
      ELSE greatest(clock_timestamp(),writers_end_at+make_interval(secs=>$5)) END
    WHERE space_id=$1 AND collection_id=$2 AND source_id=$3 AND removed_at IS NULL`, [...params, settled || cut, graceSeconds]);
  return false;
}
const keyPrefixes = (spaceId: string) => [`originals/${spaceSegment(spaceId)}/`, `staging/${spaceSegment(spaceId)}/`];

/** An interrupted or nonempty listing cannot prove the space empty. Propagate store errors for retry. */
async function removeSpacePage(blobs: ReconcilerCell['originals'], spaceId: string, spacesStop: number) {
  let found = false;
  for (const prefix of keyPrefixes(spaceId)) {
    if (monotonicNow() >= spacesStop) return { found, finished: false };
    // Reserve the last tenth for the progress or retry update.
    const page = await within(spacesStop, () => blobs.listPrefix(prefix, 100));
    if (page.cursor && !page.keys.length) return { found, finished: false };
    for (const key of page.keys) {
      if (!startsWith(key, prefix)) throw new Error('Unexpected key in originals listing');
      found = true;
      if (monotonicNow() >= spacesStop) break;
      await within(spacesStop, () => blobs.delete(key));
    }
  }
  return { found, finished: true };
}

const SWEEP_CURSOR = 'reconcile/sweep-cursor';
/**
 * Read the stored sweep cursor through a reader the sweep owns, each read
 * bounded by `until`. On a timeout or failure the reader cancels the provider
 * body, without waiting on that cancel, and releases its lock.
 */
async function readCursor(body: ReadableStream<Uint8Array>, until: number): Promise<string> {
  const reader = body.getReader();
  const chunks: Uint8Array[] = [];
  try {
    for (;;) {
      const { done, value } = await within(until, () => reader.read());
      if (done) return Buffer.concat(chunks).toString('utf8');
      chunks.push(value);
    }
  } catch (error) {
    void reader.cancel(error).catch(() => {});
    throw error;
  } finally {
    // A runtime that still counts the cancelled read refuses the release; the body is cancelled either way.
    try { reader.releaseLock(); } catch { /* keep the read's own error */ }
  }
}
/**
 * The page cursor and the last key examined in that page. A position in any other form, such as the plain key
 * an earlier version stored, starts the pass over.
 */
function sweepPosition(checkpoint: string): [cursor: string, after: string] {
  let position: unknown;
  try { position = checkpoint ? parseJson(checkpoint) : undefined; } catch { /* not a position */ }
  return isArray(position) && position.length === 2 && typeof position[0] === 'string' && typeof position[1] === 'string'
    ? [position[0], position[1]] : ['', ''];
}
/** The attempt a stored key belongs to: its space and staging key, and whether it is the original. */
function storedAttempt(key: string): { spaceId: string; stagingKey: string; original: boolean } | null {
  const parts = key.split('/');
  if (parts.length !== 4 || (parts[0] !== 'staging' && parts[0] !== 'originals') || !parts[2] || !parts[3]) return null;
  const spaceId = Buffer.from(parts[1], 'base64url').toString('utf8');
  if (!spaceId || spaceSegment(spaceId) !== parts[1]) return null;
  return { spaceId, stagingKey: stagingKey(spaceId, parts[2], parts[3]), original: parts[0] === 'originals' };
}

/**
 * Settles upload attempts whose grant ended more than the grace period ago:
 * an interrupted or abandoned attempt fails, a failed attempt's original is
 * removed, and every remaining staging blob is removed
 * and recorded. Each attempt settles in its own transaction, and one failure
 * does not stop the rest. A failing attempt's `updated_at` is advanced, so it
 * moves behind every due attempt not tried since and cannot hold the oldest page.
 * `sweep` then finds bytes that landed after their attempt was settled.
 */
export class SourceUploadReconciler {
  constructor(private readonly cell: ReconcilerCell, private readonly graceSeconds = sourceBounds.reconcileGraceSeconds) {
    if (!isSafeInteger(graceSeconds) || graceSeconds < 0) throw new RangeError('Invalid reconciliation grace');
  }

  /**
   * Settle up to `limit` due attempts within `budgetMs`; returns how many were
   * due, so a page cut short by the budget still reads as unfinished. No
   * attempt, transaction or store call starts after the budget, and each is
   * bounded by it; one that times out leaves its attempt due and is safe to
   * land later.
   */
  async step(limit = 25, budgetMs = 10_000): Promise<number> {
    if (!isSafeInteger(limit) || limit < 1 || limit > 500) throw new RangeError('Invalid reconciliation limit');
    if (!isSafeInteger(budgetMs) || budgetMs < 1) throw new RangeError('Invalid reconciliation budget');
    const until = monotonicNow() + budgetMs;
    const due = await transact(this.cell.pool, db => db.query(`SELECT a.space_id,a.collection_id,a.grant_id,a.attempt_id
      FROM source_upload_attempts a JOIN source_upload_grants g USING (space_id,collection_id,grant_id)
      WHERE a.staging_removed_at IS NULL AND g.expires_at < clock_timestamp()-make_interval(secs=>$2)
      ORDER BY a.updated_at LIMIT $1`, [limit, this.graceSeconds]), until);
    const errors: unknown[] = [];
    let failed = 0;
    for (const row of due.rows) {
      if (monotonicNow() >= until) break;
      const key: Key = [row.space_id, row.collection_id, row.grant_id, row.attempt_id];
      try {
        const attempt = await transact(this.cell.pool, async db => {
          const row = (await db.query(`SELECT state,staging_key,observed_sha256 FROM source_upload_attempts
            WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3 AND attempt_id=$4 AND staging_removed_at IS NULL
            FOR UPDATE SKIP LOCKED`, key)).rows[0];
          if (row && (row.state === 'receiving' || row.state === 'verified')) await failAttempt(db, key, 'abandoned');
          return row;
        }, until);
        if (!attempt) continue;
        // No write starts after the grant's expiry, and one refused at it
        // reports failure promptly, so a copy can still land after this
        // removal; `sweep` finds it once the attempt has settled.
        if (attempt.state !== 'committed' && attempt.observed_sha256) await within(until, () => removeOriginal(this.cell, key));
        await removeStaging(this.cell, key, String(attempt.staging_key), true, until);
      } catch (error) {
        failed++;
        errors.push(error);
        // No deferral starts after the budget; the attempt is retried on a later tick.
        if (monotonicNow() >= until) break;
        await transact(this.cell.pool, db => db.query(`UPDATE source_upload_attempts SET updated_at=clock_timestamp()
          WHERE space_id=$1 AND collection_id=$2 AND grant_id=$3 AND attempt_id=$4 AND staging_removed_at IS NULL`, key), until)
          .catch((deferral: unknown) => { errors.push(deferral); });
      }
    }
    if (errors.length) throw new AggregateError(errors, `${failed} upload attempts did not settle`);
    return due.rows.length;
  }

  /**
   * Enforce retention for deletions within `budgetMs`: remove the bytes of
   * up to `limit` deleted sources, then, for up to `limit` erased spaces,
   * delete a page of each one's original and staging keys. Every phase
   * deadline is fixed from the call's start, in fiftieths of the budget, never
   * from how long an earlier call took, so no phase can take a later one's
   * slice. The source page, which reads each erasure's state and whether a
   * space erasure is due, ends by 20/50. With a space due, source store calls
   * end 20/50 after that page was read but by 28/50 at the latest, so a slow
   * read still leaves them at least 8/50 (800 ms at 5 s) for store calls, and
   * a call longer than that is cut as unfinished; source transactions
   * (checkpoints and retry turns) end 4/50 later, by 32/50, and no source call
   * runs past that. With none due, nothing waits for the spaces' windows, so
   * the sources use them: store calls end by 45/50 and transactions by the
   * budget, and a space found due by then still gets any time left. The space
   * page has until 42/50, a fifth of the budget or more of its own when a
   * space was due, and space store calls end by 45/50, so once the space page
   * is read there are always 3/50 of the budget left for a store call, and
   * the last tenth records each attempted space's progress or retry turn. At
   * `erase(25, 5000)` with a space due: source page by 2000 ms, source store
   * calls by 2800 ms, source transactions by 3200 ms, space page by 4200 ms
   * (1000 ms after the sources' latest end), space store calls by 4500 ms
   * (300 ms after the page's), space records by 5000 ms; with none due,
   * source store calls by 4500 ms and source transactions by 5000 ms.
   * Erasure is recorded complete only by a removal, or for a space an empty
   * listing, that started after every write to its keys could have landed (the last
   * grant's end plus the grace) and before the sweep last found one of its
   * keys. Each erasure attempted moves behind every due one not tried since,
   * so a failing one cannot hold the oldest page; within a source erasure, a
   * key whose delete failed or was cut is selected and tried after its other
   * keys, so it cannot hold them either, and a healthy key is tried within the
   * bound `eraseOriginal` states: one tick per stalled key ahead of it with a
   * space due, and at least two stalled keys a tick with none. A call cut short by its phase's deadline is
   * unfinished, not a failure. Returns how many erasures were due. Failures
   * are reported together; each erasure is retried later.
   */
  async erase(limit = 25, budgetMs = 10_000): Promise<number> {
    if (!isSafeInteger(limit) || limit < 1 || limit > 500) throw new RangeError('Invalid erasure limit');
    if (!isSafeInteger(budgetMs) || budgetMs < 1) throw new RangeError('Invalid erasure budget');
    const start = monotonicNow();
    const until = start + budgetMs;
    // Fixed from the start: the source page's end, the latest source store end, the space page's end and the space
    // store calls' end, so no slow call moves a later phase's window.
    const by = (fiftieths: number) => start + budgetMs * fiftieths / 50;
    const pageEnd = by(20);
    const sourcesLatest = by(28);
    const spacePageEnd = by(42);
    const spacesStop = by(45);
    const errors: unknown[] = [];
    // A call its phase's budget cut short is unfinished work, not a failure.
    const failed = (error: unknown) => { if (!(error instanceof CleanupTimeout && error.atBudget)) errors.push(error); };
    const pool = this.cell.pool;
    const grace = this.graceSeconds;
    // A source page that cannot be read still leaves the spaces their turn. It reads each erasure's state too.
    const sources = await transact(pool, db => db.query(`${ERASURE_STATE}
      WHERE x.removed_at IS NULL AND x.next_attempt_at<=clock_timestamp()
      ORDER BY x.next_attempt_at,x.space_id,x.collection_id,x.source_id LIMIT $2`, [grace, limit]), pageEnd)
      .then(result => result.rows, (error: unknown) => { failed(error); return []; });
    // With a space due, their store time starts once their page is read, so a slow read still leaves them a store
    // call, but it never moves past its fixed latest end: the spaces' window starts by `sourcesEnd` however slow the
    // source calls are. With none due, the spaces' windows are theirs: store calls by `spacesStop`, records by `until`.
    const spacesDue = sources.some(row => row.spaces_due !== false);
    const sourcesStop = spacesDue ? Math.min(sourcesLatest, monotonicNow() + budgetMs * 20 / 50) : spacesStop;
    const sourcesEnd = spacesDue ? sourcesStop + budgetMs * 4 / 50 : until;
    for (const row of sources) {
      if (monotonicNow() >= sourcesStop) break;
      const ids = [row.space_id, row.collection_id, row.source_id];
      try { await eraseOriginal(this.cell, ids, sourcesStop, sourcesEnd, grace, row); }
      catch (error) {
        failed(error);
        await transact(pool, db => db.query(`UPDATE original_erasures SET next_attempt_at=clock_timestamp()
          WHERE space_id=$1 AND collection_id=$2 AND source_id=$3 AND removed_at IS NULL`, ids), sourcesEnd)
          .catch(failed);
      }
    }
    // A space page that cannot be read is reported with the sources' failures; one its deadline cut short is
    // unfinished, and the spaces keep their place.
    const spaces = monotonicNow() >= spacePageEnd ? [] : await transact(pool, db => db.query(`SELECT space_id,observed::text AS observed,
        to_char(requested_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS requested,
        clock_timestamp()>=writers_end_at+make_interval(secs=>$2) AS settled
      FROM space_erasures WHERE originals_removed_at IS NULL AND next_attempt_at<=clock_timestamp()
      ORDER BY next_attempt_at,space_id LIMIT $1`, [limit, grace]), spacePageEnd)
      .then(result => result.rows, (error: unknown) => { failed(error); return []; });
    for (const row of spaces) {
      if (monotonicNow() >= spacesStop) break;
      const spaceId = String(row.space_id);
      try {
        const { found, finished } = await removeSpacePage(this.cell.originals, spaceId, spacesStop);
        // Only a listing that found nothing, after the space's writers ended, records completion against the request it
        // saw, and only if the sweep found none of the space's keys since that request was read.
        const complete = finished && !found && row.settled === true;
        await transact(pool, db => complete
          ? db.query(`UPDATE space_erasures SET originals_removed_at=clock_timestamp()
            WHERE space_id=$1 AND requested_at=$2::timestamptz AND observed=$3::bigint AND originals_removed_at IS NULL`,
          [spaceId, row.requested, row.observed])
          : db.query(`UPDATE space_erasures SET next_attempt_at=CASE WHEN $2 THEN clock_timestamp()
              ELSE greatest(clock_timestamp(),writers_end_at+make_interval(secs=>$3)) END
            WHERE space_id=$1 AND originals_removed_at IS NULL`, [spaceId, found || !finished, grace]), until);
      } catch (error) {
        failed(error);
        await transact(pool, db => db.query(`UPDATE space_erasures SET next_attempt_at=clock_timestamp()
          WHERE space_id=$1 AND originals_removed_at IS NULL`, [spaceId]), until).catch(failed);
      }
    }
    if (errors.length) throw new AggregateError(errors, 'Deleted evidence bytes were not all erased');
    return sources.length + spaces.length;
  }

  /**
   * Delete stored bytes no attempt needs any more, found by listing the bucket
   * rather than by the ledger, so a write R2 confirmed after its attempt
   * settled is found on a later pass however late it landed. A failed
   * attempt's staging and original and a committed attempt's staging are
   * deleted; a committed original, a live attempt's bytes and keys the ledger
   * does not know are kept. Both states are final, so a delete that lands
   * late is safe. Each call examines up to `limit` keys after a cursor kept in
   * the bucket, within `budgetMs`; a lost cursor restarts the pass, and a
   * cursor body cut off by the budget is cancelled. No store
   * call or transaction starts after the budget, and deletes stop a fifth of
   * it early so the cursor can still advance past slow keys. Returns how many
   * keys it examined.
   */
  async sweep(limit = 100, budgetMs = 5_000): Promise<number> {
    if (!isSafeInteger(limit) || limit < 1 || limit > 1000) throw new RangeError('Invalid sweep limit');
    if (!isSafeInteger(budgetMs) || budgetMs < 1) throw new RangeError('Invalid sweep budget');
    const until = monotonicNow() + budgetMs;
    const blobs = this.cell.originals;
    const stored = await within(until, () => blobs.get(SWEEP_CURSOR), late => void late?.body.cancel().catch(() => {}));
    const checkpoint = stored ? await readCursor(stored.body, until) : '';
    // R2 cursors are opaque. If the delete budget cut a page short, resume
    // inside the same page by key, since deleted keys can shift its indices.
    let [cursor, after] = sweepPosition(checkpoint);
    let refused = false;
    const page = await within(until, () => blobs.listPrefix('', limit, cursor || undefined)).catch((error: unknown) => {
      // Time that ran out says nothing about the cursor. Any other failure could repeat on every pass.
      if (!cursor || error instanceof CleanupTimeout) throw error;
      refused = true;
      cursor = after = '';
      return within(until, () => blobs.listPrefix('', limit));
    });
    if (after) page.keys = page.keys.filter(key => Buffer.compare(Buffer.from(key), Buffer.from(after)) > 0);
    const owners = page.keys.map(storedAttempt);
    const known = owners.flatMap((owner, index) => owner ? [{ ...owner, index }] : []);
    // A deleted source's original and every key of an erased space are final too, so they go as well. Finding
    // any key of a deleted source's grant, or of an erased space, counts against its erasure and reopens it in
    // this statement, before the delete: the erasure reads pending until `erase` removes the key again, or lists
    // the space empty, after this finding, so neither a failed delete here nor a completion already in flight
    // can record it erased.
    const ended = new Set((await transact(this.cell.pool, db => db.query(`WITH m AS (SELECT k.index,k.space_id,k.original,k.key,
        a.state,g.collection_id,g.source_id,COALESCE(e.tombstone,false) AS source_deleted,
        EXISTS (SELECT 1 FROM spaces s WHERE s.space_id=k.space_id AND s.lifecycle='deleted') AS space_deleted
      FROM unnest($1::text[],$2::text[],$3::boolean[],$4::int[],$5::text[]) AS k(space_id,staging_key,original,index,key)
      LEFT JOIN source_upload_attempts a ON a.space_id=k.space_id AND a.staging_key=k.staging_key
      LEFT JOIN source_upload_grants g ON g.space_id=a.space_id AND g.collection_id=a.collection_id AND g.grant_id=a.grant_id
      LEFT JOIN entity_refs e ON e.space_id=g.space_id AND e.collection_id=g.collection_id AND e.kind='source'
        AND e.entity_id=g.source_id),
    spaces_reopened AS (UPDATE space_erasures x SET originals_removed_at=NULL,observed=x.observed+1,
        next_attempt_at=clock_timestamp()
      WHERE x.space_id IN (SELECT m.space_id FROM m WHERE m.space_deleted) RETURNING 1),
    sources_reopened AS (UPDATE original_erasures x SET removed_at=NULL,observed=x.observed+1,next_attempt_at=clock_timestamp(),
        found_keys=ARRAY(SELECT DISTINCT k FROM unnest(x.found_keys||f.keys) AS k ORDER BY k)
      FROM (SELECT m.space_id,m.collection_id,m.source_id,array_agg(m.key) AS keys FROM m WHERE m.source_deleted
        GROUP BY m.space_id,m.collection_id,m.source_id) f
      WHERE x.space_id=f.space_id AND x.collection_id=f.collection_id AND x.source_id=f.source_id RETURNING 1)
    SELECT m.index FROM m WHERE m.state='failed' OR (m.state='committed' AND (NOT m.original OR m.source_deleted))
      OR m.space_deleted`,
    [known.map(k => k.spaceId), known.map(k => k.stagingKey), known.map(k => k.original), known.map(k => k.index),
      known.map(k => page.keys[k.index])]), until))
      .rows.map(row => Number(row.index)));
    const errors: unknown[] = [];
    const deletesUntil = until - budgetMs / 5;
    let examined = 0;
    for (const [index, key] of page.keys.entries()) {
      if (monotonicNow() >= deletesUntil) break;
      if (ended.has(index)) await within(deletesUntil, () => blobs.delete(key)).catch((error: unknown) => { errors.push(error); });
      examined++;
    }
    // A finished pass starts over; a failed delete is retried on the next pass.
    let next = refused ? '' : checkpoint;
    if (examined === page.keys.length) next = page.cursor ? serialized([page.cursor, '']) : '';
    else if (examined) next = serialized([cursor, page.keys[examined - 1]]);
    if (next !== checkpoint) {
      const bytes = Buffer.from(next, 'utf8');
      await within(until, () => blobs.put(SWEEP_CURSOR, bytes, { bytes: bytes.byteLength, contentType: 'text/plain' }))
        .catch((error: unknown) => { errors.push(error); });
    }
    if (errors.length) throw new AggregateError(errors, 'Stored upload bytes sweep did not finish');
    return examined;
  }
}
