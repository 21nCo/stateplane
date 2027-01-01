import type {
  DriveNode, DriveReceipt, DriveRoot, DriveVersion, NodeRef, Page, Parent
} from '@stateplane/contracts';
import type { JobPort } from '../host.js';
import type {
  ChunkManifest, DriveAccess, DriveAdmission, DriveBlob, DriveHistory, DriveIntent, DriveLock, DriveResult,
  DriveScope, FeedEntry, LockTarget, NamedChild, NewDriveEvent, ScratchEntry, StoredPart, StoredVersion, UploadSession
} from './types.js';

/**
 * A transaction covers exactly one authenticated space. Resolve and fence fresh
 * credential, placement, policy, kind, lifecycle and each explicit grant before
 * effects or disclosure. No grant implies another. Only the owner may use the
 * reserved root. No access list entry is needed for filtered discovery. Empty
 * access never authorizes arbitrary content. Reject incompatible kinds.
 *
 * Fence the virtual space namespace before collection locks when affected.
 * Serialize structure and lock acquisition by collection in unsigned UTF-8 ID
 * order, including both endpoints and original receipt scopes. Discover and
 * revalidate hidden scopes internally or abort on lock inversion. Lock parents
 * and affected ancestors. Every call below joins this transaction.
 *
 * On callback return seal and drain, roll back any failure or incomplete fact
 * set, finalize receipts and recheck all authority, expiry and cancellation
 * immediately before commit. Return detached results only after acknowledgment.
 * COMMIT_OUTCOME_UNKNOWN never retries implicitly. A provisional receipt inside
 * the callback is private. No provider streams or other external effects here.
 */
export interface DriveStore {
  /** Jobs only. Fence expired sessions across actors before returning private cleanup work. Every other ended session
   * (verified, failed, aborted) is due as well, a minute after its last change. Only cleaned() records the end, in
   * cleanedAt, so a failed cleanup stays eligible. Sessions of another placement have their bytes elsewhere: skip them. Actor-scoped stores reject this operation. */
  expireUploads(limit: number, deadline: number): Promise<ExpiredUpload[]>;
  /** Jobs only. Uploads pending for at least pendingMs, across actors and placements, with an ID after the given one and
   * in byte order of the ID. Actor-scoped stores reject this operation. */
  stalledUploads(pendingMs: number, after: string, limit: number, deadline: number): Promise<StalledUpload[]>;
  transaction<T>(scope: DriveScope, run: (tx: DriveTx) => Promise<T>): Promise<T>;
}

export interface StalledUpload {
  sessionId: string;
  /** A write transaction as the actor and under the placement of the session, with files:write on its collection only.
   * It needs no live credential, grant or current placement, because those may be why the upload is still pending.
   * All else holds as in a transaction of the actor. */
  transaction<T>(run: (tx: DriveTx) => Promise<T>): Promise<T>;
}

export interface ExpiredUpload {
  stagingKey: string;
  providerUploadId: string | null;
  /** Call it only after the provider confirmed the abort and the deletion of the staging object. */
  cleaned(): Promise<void>;
}

/** A null expectedRevision always means insert only. Every other CAS increments once
 * or fails REVISION_CONFLICT with authorized current revision and digest only.
 * Page cursors are authenticated and bind credential, space, collection, policy,
 * placement, operation, filters, last tuple and expiry. Check grants before decoding. */
export interface DriveTx extends JobPort {
  readonly scope: DriveAdmission;
  /** Authority time for leases and expiry, in Unix milliseconds. */
  now(): Promise<number>;
  require(access: readonly DriveAccess[]): Promise<void>;
  recheck(): Promise<void>;
  /** Whether the caller holds this grant, without a refusal. It admits nothing and never fails for a missing grant
   * or collection. Recheck a yes with all other authority before the commit. */
  allows(access: DriveAccess): Promise<boolean>;

  /** Filter before paging, including lookahead. Use name key then stable ID in byte order. */
  roots(deleted: boolean, cursor?: string): Promise<Page<DriveRoot>>;
  root(collectionId: string, deleted?: boolean): Promise<DriveRoot | null>;
  /** Check the shared namespace of visible folder names and reserved top-level files
   * without exposing a colliding entry. The reserved backing name is never a public path. */
  assertRootNameFree(nameKey: string, except?: NodeRef | { collectionId: string }): Promise<void>;
  /** Create includes the fixed version and Drive collection identity. Renames never change that identity.
   * A live save runs assertRootNameFree and checkPaths for the whole live tree itself, also on rename and restore.
   * A delete fails VERSION_PENDING while any upload of the collection is pending, and meets every live lock in the
   * collection as saveNode says for a folder. */
  saveRoot(root: DriveRoot, expectedRevision: number | null): Promise<void>;
  /** Require a live root and ancestor chain for every ID, history and version read.
   * Deleted mode selects only direct tombstones eligible for authorized restore. */
  node(ref: NodeRef, deleted?: boolean): Promise<DriveNode | null>;
  child(name: NamedChild): Promise<DriveNode | null>;
  list(parent: Parent, deleted: boolean, cursor?: string): Promise<Page<DriveNode>>;
  /** Live folders from root down through parentId. Fail on cycles, hidden or non-folder parents. */
  ancestors(parent: Parent): Promise<DriveNode[]>;
  /** Parent first, including the live starting node. Never truncate a copy or crossing.
   * Refuse overflow with SUBTREE_TOO_LARGE. Do not resurrect hidden descendants. */
  subtree(ref: NodeRef, limit: number): Promise<DriveNode[]>;
  /** Validate the entire resulting path of every affected live descendant under the structural fence.
   * Parent cycles, depth and byte overflows fail before effects, including on root rename and restore. */
  checkPaths(target: NodeRef | { collectionId: string }, newPath: readonly string[]): Promise<void>;
  /** Enforce live sibling uniqueness including null parents (ALREADY_EXISTS), immutable kind
   * and current parent visibility. One tombstone hides the subtree. Restore needs a free name.
   * A same-collection move preserves ID. A crossing creates new IDs and version-one files
   * from verified references, then tombstones the source atomically.
   * A delete fails LOCKED while another credential holds a live lock on the node, on a node below it or on a free name
   * below it. Start from the live locks of the collection and walk up, so that the size of the tree does not matter.
   * Locks of the same credential do not stop it.
   * The callers rely on these checks and do not make them all themselves, so every save makes them in this transaction:
   * - Paths: a live save checks depth and bytes of its own path and of every live descendant, as checkPaths does. This
   *   includes create, rename and restore. The root name counts, except for the reserved root.
   * - Reserved root: it holds only files at its top. The name of a live one must be free as assertRootNameFree says,
   *   otherwise ALREADY_EXISTS.
   * - Pending uploads: VERSION_PENDING for a new head version while the head is pending, and for a delete while an
   *   upload to the node or below it is pending.
   * - Lock revision: a live lock on the node with the revision before this save as its base gets the new revision as
   *   its base, whoever saves. The holder can then refresh, check and write again with the same token. */
  saveNode(node: DriveNode, expectedRevision: number | null): Promise<void>;
  /** Record one immutable post-image per changed revision, including every node of a copied tree. */
  appendHistory(entry: DriveHistory<DriveNode | DriveRoot>): Promise<void>;
  nodeHistory(ref: NodeRef, revision: number): Promise<DriveHistory<DriveNode> | null>;
  rootHistory(collectionId: string, revision: number): Promise<DriveHistory<DriveRoot> | null>;
  version(ref: NodeRef, version: number): Promise<StoredVersion | null>;
  versions(ref: NodeRef, cursor?: string): Promise<Page<DriveVersion>>;
  /** Immutable digest, length, type and author. A pending head preserves verifiedVersion.
   * A copied file starts at version one and references verified bytes in this space only. */
  appendVersion(version: StoredVersion): Promise<void>;
  /** Transition pending once under matching session and fence. A superseded job must never
   * advance pointers. A visible head transition increments node revision with history and event. */
  finishVersion(ref: NodeRef, version: number, sessionId: string, fence: number, state: 'verified' | 'failed'): Promise<void>;

  /** Identity is space, credential, operation and key. Serialize contenders. Reauthorize
   * requested and stored endpoints before mismatch or replay, including the original grants.
   * Compare canonical digest before CAS. Expiry is a new request. Deny misses in readOnly. */
  receipt(intent: DriveIntent): Promise<DriveReceipt | null>;
  /** Fill the reserved receipt exactly once. A replay preserves all facts except replayed.
   * receipt and saveReceipt return views private to this callback, which may blank a field in them. The stored receipt
   * keeps every fact. Finalizing sets the two times, and nothing else, in the stored receipt and in each view of it. */
  saveReceipt(intent: DriveIntent, result: DriveResult): Promise<DriveReceipt>;
  /** Audit and immutable local event, pending marker and drive.changed intent together.
   * Same-collection move has one event. Crossing writes a target create and a source
   * delete in the same transaction. Neither names the other collection or its path. */
  appendEvent(event: NewDriveEvent): Promise<void>;
  /** Publish committed markers only, serialized per collection. Atomically assign unique
   * positions and remove published markers. Read strictly after position (zero starts).
   * Empty pages preserve the last safe position. Never page by writer time or sequence. */
  feed(collectionId: string, after: number, limit: number): Promise<FeedEntry[]>;

  /** Depth-zero lock by node or normalized absent path, including top-level null parents.
   * Every writer checks all affected source and destination identities under the same fence. */
  lock(target: LockTarget): Promise<DriveLock | null>;
  /** Prune expired holders before unique acquisition. Bind node base revision or absence.
   * Conflicts return LOCKED without holder information. Persist only a token digest. */
  acquire(lock: DriveLock): Promise<void>;
  /** Transfer an absent-path lock atomically to the node now at that name. A node that already has a live lock
   * of the same credential keeps that one, and the absent-path lock ends. Another holder's lock gives LOCKED. */
  bindLock(name: NamedChild, ref: NodeRef, tokenDigest: string): Promise<void>;
  release(target: LockTarget, tokenDigest: string): Promise<void>;
  /** Credential-private and TTL bounded. Excluded from tree, feed, history and export. */
  scratch(name: NamedChild): Promise<ScratchEntry | null>;
  saveScratch(name: NamedChild, entry: ScratchEntry | null): Promise<void>;

  /** Actor-private lookup. Replay opening under the same key only for the same digest and destination. */
  opened(idempotencyKey: string, collectionId: string, requestDigest: string): Promise<UploadSession | null>;
  session(sessionId: string): Promise<UploadSession | null>;
  /** Null inserts, otherwise CAS current fence and advance it. Identity, target, digest,
   * declared size and part geometry never change. Abort/expiry fence out in-flight work.
   * Completion commits result, pending version and drive.verify together. */
  saveSession(session: UploadSession, expectedFence: number | null): Promise<void>;
  parts(sessionId: string): Promise<StoredPart[]>;
  /** Reserve before transfer. CAS session and part attempt on return. Accepted parts are
   * immutable. A slot in writing is never given to a second attempt, also not after leaseUntil, because the first
   * provider call may still write: RECEIPT_PENDING. The caller then ends the session. Never complete while provider writes can still replace an accepted part. */
  savePart(part: StoredPart, sessionFence: number, expectedAttempt: number | null): Promise<void>;

  /** Internal only. Digest knowledge gives no authority to attach or read content. */
  blob(sha256: string): Promise<DriveBlob | null>;
  /** Register only independently verified immutable content. Deduplicate within one space. */
  saveBlob(blob: DriveBlob): Promise<void>;
  /** Fence collection against new refs. Check versions, staging, manifests, scratch,
   * backup and export pins before reserving cleanup. The staging of a cleaned session no longer counts. Never use the original-source sweeper. */
  referenced(objectKey: string): Promise<boolean>;
  manifest(sha256: string): Promise<ChunkManifest | null>;
  /** Immutable side object bound to the verified blob and digest. Include the final short chunk. */
  saveManifest(manifest: ChunkManifest): Promise<void>;
}

/** Internal application hooks. Verification runs outside a transaction until the final fenced promotion. */
export interface DriveHooks {
  /** Authorize and replay before invoking apply. New work must check locks and CAS and append all facts. */
  withDriveMutation(tx: DriveTx, command: DriveIntent, apply: () => Promise<DriveResult>): Promise<DriveReceipt>;
  assertDriveLocks(tx: DriveTx, targets: readonly LockTarget[], token?: string): Promise<void>;
  appendDriveEvent(tx: DriveTx, event: NewDriveEvent): Promise<void>;
  /** Bound to the job's trusted space and placement. Hash immutable staging from byte zero
   * and compute chunk digests in one pass. Recheck session, fence, authority, target,
   * placement and version at promotion. Failed checks never replace verified content. */
  verifyUpload(sessionId: string, fence: number, signal: AbortSignal): Promise<void>;
  /** Jobs only. Fail every version that waited longer than pendingTtlMs for its verification. An upload that cannot be
   * failed is named in left and does not stop the others. */
  failStalledUploads(signal: AbortSignal): Promise<{ failed: number; left: string[] }>;
}
