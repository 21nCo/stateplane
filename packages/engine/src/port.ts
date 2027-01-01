import type { RecordRef } from '@stateplane/contracts';
import type {
  AdmittedScope, ClaimChange, ClaimDeletion, ClaimPage, ClaimQuery, ClaimRef, ClaimState, CollectionRef,
  CollectionVersion, CommittedChange, EndpointRef, EndpointState, EventPage, EventQuery, ExtractionState,
  GrantChange, LinkChange, LinkPage, LinkQuery, LinkRef, LinkState, PolicyFacts, ProjectionState,
  ReceiptHandle, ReceiptKey, ReceiptReservation, RecordChange, RecordFilter, RecordPage, RecordQuery,
  RecordState, ReservationChange, SchemaChange, ScopedKey, ScopeRef, SourceRef, SourceState
} from './types.js';

/**
 * One atomic authority boundary per call. Never trust a client-supplied admission.
 * Snapshot the inputs and check credential binding, placement, lifecycle, policy,
 * kind and all requested grants against fresh authority before the callback.
 * An empty list grants no content access. Allow owner discovery and definition
 * of a missing collection under the space fence. No provider I/O in the callback.
 *
 * Fence the space first, then all involved collections in unsigned UTF-8 ID
 * order, then grants and endpoint identities in deterministic order. Include
 * original receipt, cited and linked scopes. Discover extra scopes internally
 * without disclosure, acquire in order and revalidate, or abort on inversion.
 * Never replay the callback implicitly. All methods join this unit of work.
 *
 * Seal the callback on return, settle outstanding operations and roll back on
 * any failure (including caught store failures), incomplete write or abort.
 * Waiting for another transaction ends at the deadline or abort with RATE_LIMITED.
 * Recheck every scope, expiry, policy and placement immediately before commit,
 * including reads. Account for a policy increment made by this transaction.
 * Return detached values only after acknowledgment. On uncertain commit discard
 * the session and throw COMMIT_OUTCOME_UNKNOWN. No speculative retry or receipt.
 * Domain failures expose EngineFailure codes, never provider-specific details.
 */
export interface EngineStore {
  transaction<T>(scope: AdmittedScope, run: (tx: EngineTx) => Promise<T>): Promise<T>;
}

/** Trusted engine use only. No transaction handle remains usable outside its callback. */
export interface EngineTx {
  readonly scope: AdmittedScope;
  /** Fail as a unit on denial. Report fresh authorized facts in input order, regardless of lock order. */
  policy(scopes: readonly ScopeRef[]): Promise<PolicyFacts[]>;
  /**
   * Run one whole engine mutation. Queue it behind the earlier ones of this transaction, so no two
   * interleave. A rejection, with any reason or none, makes the transaction rollback-only even if the
   * callback catches it, and the mutations queued behind it fail with the same error. Settle the queue
   * before commit and before rollback, and pass on the error of a callback that throws. Once the callback has returned or thrown, admit nothing more and reject every other
   * call on its handle. Only mutations admitted before go on, through the handle passed to them here.
   * That handle admits no mutation, because the inner one would wait for the outer one for ever.
   * A mutation asked for on the ended handle while admitted ones still finish also undoes the transaction.
   */
  mutation<T>(run: (tx: EngineTx) => Promise<T>): Promise<T>;
  /** Revalidate all accumulated fences, including time-based expiry. Commit always repeats this check. */
  recheck(): Promise<void>;
  /** Owner session only. Replace the complete validated grant or revoke, CAS policy, bump and audit atomically. */
  mutateGrant(change: GrantChange): Promise<{ policyVersion: number }>;
  /** Current definition and readiness under a discovery or internal write grant, for the confirmed owner under any. Reject Drive collections. */
  collection(ref: CollectionRef): Promise<CollectionVersion>;
  /** Discovery filters before limiting. Return only collections visible under current v1 discovery grants. */
  collections(limit: number, after?: string): Promise<CollectionVersion[]>;
  /** Append an immutable validated version, CAS or SCHEMA_CONFLICT, track unbuilt indexes and audit together.
   * Require schema:write on revision. A definition whose slug names another collection, or a first
   * version other than 1, fails SCHEMA_UNSUPPORTED before the version check, and an expected version
   * that is no positive integer INVALID_ARGUMENT before both. Never relabel already accepted records. */
  define(change: SchemaChange): Promise<CollectionVersion>;

  /** Live records:read lookup. A records:write grant never opens it, also not during a mutation. */
  record(ref: RecordRef): Promise<RecordState | null>;
  /** For the engine's own validation only: lock the live record that a mutation is about to change, under
   * records:write and after a fresh receipt for anything but a create. One receipt opens one record, and
   * only that one may then change. Never hand the result to the caller. */
  preimage(ref: RecordRef): Promise<RecordState | null>;
  /** Live records:read lookup. Generated IDs are exact, external text is normalized, never fall back across modes. */
  byKey(key: ScopedKey): Promise<RecordState | null>;
  /**
   * Stage one records:write post-image against the current definition or fail SCHEMA_CONFLICT.
   * Allocate immutable ID and typed key on create at revision 1. Otherwise require a live record
   * and exact revision or fail NOT_FOUND / REVISION_CONFLICT. Increment once, including deletes.
   * Replace the full typed index set (remove on delete). Serialize against competing writes
   * and link creation. Do not commit without reservations, deletion policy and matching facts.
   */
  compareAndSet(change: RecordChange): Promise<RecordState>;
  /**
   * Bind key and all derived non-null unique tuples to the staged revision atomically.
   * Replace releases only superseded tuples of that owner. Retain on tombstone preserves
   * every reservation. An external key that is taken fails KEY_RESERVED, live or deleted, and before
   * any tuple. A tuple of another live owner fails UNIQUE_CONFLICT, of a tombstone KEY_RESERVED.
   */
  reserveKeys(change: ReservationChange): Promise<void>;
  /**
   * Serialize (space, credential, operation, idempotency key). Require current write grants
   * on requested and original collections before revealing even contention or mismatch.
   * Expired means new. In a readOnly space allow only committed replay, denying a miss
   * before payload validation. A readOnly collection denies writes including replay.
   * On contention wait within budget or fail RECEIPT_PENDING. For replay the engine checks
   * validated request digest (IDEMPOTENCY_MISMATCH) before schema or revision checks.
   * Never consume the identity on failure or let an unmatched reservation commit. A replayed receipt
   * that expires before the commit fails the whole transaction with RECEIPT_EXPIRED.
   */
  receipt(key: ReceiptKey, requested: CollectionRef): Promise<ReceiptReservation>;
  /**
   * Match the exact staged revision and reservation. Append one immutable audit/event,
   * publication marker, pending projection and durable delivery intent atomically with
   * the record and receipt. Replays skip this step. Finalize timestamps under authority.
   */
  appendFacts(change: CommittedChange): Promise<ReceiptHandle>;

  /**
   * Live records:read keyset page. At most 16 AND predicates and 16 values per in,
   * allowlisted ready fields only, 1..100 rows and 2 MiB canonical data. Explicit
   * null alone matches isNull. Default createdAt then ID ascending. For a scalar
   * sort reverse missing < null < typed value on descent, always tie by ID ascending.
   * Compare raw UTF-8 strings and full UTC instants. Authenticate canonical cursors
   * after authorization, binding principal, credential, space, collection, policy,
   * placement, schema, operation, query, last tuple and expiry. Bind the validated query, never the
   * caller's property order. Check the limit before the declarations. An undeclared or unready field and a kind other than the declared one fail
   * SCHEMA_CONFLICT, a malformed value INVALID_ARGUMENT. The last page has no cursor. No snapshot across pages.
   */
  query(query: RecordQuery): Promise<RecordPage>;
  /** Same visibility and filter checks. Reject cursors. Return the exact statement count or fail, never truncate. */
  count(filter: RecordFilter): Promise<number>;
  /** As count, short-circuit on the first match. */
  exists(filter: RecordFilter): Promise<boolean>;
  /** events:read, 1..100 committed facts in serialized publication order. Publish only committed
   * markers, never advance over an uncommitted writer. Every page with events returns a cursor to poll
   * from, also at the end, and an empty page returns the given one. Unlike a page cursor it only names a
   * place in this feed: it does not expire and survives a new limit, schema or policy version. */
  events(query: EventQuery): Promise<EventPage>;
  /** Status of the latest revision, also of a deletion. Current only for matching authoritative revision
   * and generation. Never change the saved receipt. */
  projection(ref: RecordRef): Promise<ProjectionState>;

  /** Live sources:read metadata, excluding provider locations. Recheck after external content access. */
  evidence(ref: SourceRef): Promise<SourceState | null>;
  /** Same access as evidence. Omission selects latest. Preserve half-open code point to byte offsets. */
  extraction(ref: SourceRef, version?: number): Promise<ExtractionState | null>;
  /** claims:read plus sources:read on every citation across revisions. Hidden or deleted evidence hides the claim. */
  claim(ref: ClaimRef, revision?: number): Promise<ClaimState | null>;
  /** Latest visible revisions only. Apply evidence visibility before filtering and pagination, including lookahead. */
  claims(query: ClaimQuery): Promise<ClaimPage>;
  /**
   * Create under claims:write, with credential-bound idempotency. Require sources:read on all old
   * and new citations and validate extraction ranges. Revise/delete also need claims:read.
   * Review requires claims:review and claims:read. CAS the latest revision after replay checks.
   * New statements start unreviewed. Acceptance appends a review only and NEVER writes a record.
   * Delete hides all revisions and enforces incident link policy. Record audit, immutable response
   * and durable event intent together. Release results only after transaction acknowledgment.
   */
  appendClaim(change: ClaimChange): Promise<ClaimState | ClaimDeletion>;

  /** Resolve live same-space endpoints in input order, locking by kind, collection and ID in byte order.
   * Require both sides' read grants including claim evidence. No partial results on failure. */
  endpoints(refs: readonly EndpointRef[]): Promise<EndpointState[]>;
  /** A link grants nothing. Check both endpoints and their transitive visibility before returning a live link. */
  link(ref: LinkRef): Promise<LinkState | null>;
  /** List owned links or both directions at an endpoint. Filter invisible links before pagination and lookahead. */
  links(query: LinkQuery): Promise<LinkPage>;
  /**
   * Explicit changes require both endpoints' read and write grants. Owner must be an endpoint
   * collection. Deleting names the link alone. A link that is already deleted, also one detached with
   * its endpoint, replays and changes nothing. Serialize create/replay and deletion with endpoint liveness and append durable
   * facts atomically. For endpoint deletion inspect ALL incident edges internally. Any restrict
   * vetoes with LINK_RESTRICTED without identifying the edge. Otherwise detach all in this same
   * transaction, exposing no hidden edge (return null). Never commit a dangling live link.
   */
  applyLinks(change: LinkChange): Promise<LinkState | null>;
}
