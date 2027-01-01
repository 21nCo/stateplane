import type {
  DriveEvent, DriveNode, DriveOperation, DriveReceipt, DriveRoot, DriveVersion, FileCapability,
  NodeRef, OpenUpload, Parent, UploadPart, UploadStatus, VerifiedCredential
} from '@stateplane/contracts';
import type { ByteRange } from '../host.js';

export interface ReadOptions {
  version?: number;
  /** Raw Range and If-Range values. Resolve once against the selected verified version. */
  range?: string;
  ifRange?: string;
  head?: boolean;
}
interface ContentMetadata {
  bytes: number; sha256: string; mimeType: string; version: number; revision: number;
}
/** bytes always describes the whole object. HEAD has identical status and headers and never a stream. */
export type AuthorizedContent = ContentMetadata & (
  | { status: 200; range: null; body?: ReadableStream<Uint8Array> }
  | { status: 206; range: ByteRange; body?: ReadableStream<Uint8Array> }
  | { status: 416; range: null; body?: never }
);

export interface DriveAccess { collectionId: string; capability: FileCapability }
export interface DriveScope {
  readonly credential: Readonly<VerifiedCredential>;
  readonly spaceId: string;
  readonly access: readonly DriveAccess[];
  readonly mode: 'read' | 'write' | 'replay';
  /** Unix milliseconds. */
  readonly deadline: number;
  readonly signal?: AbortSignal;
}
export interface DriveAdmission extends DriveScope {
  readonly principalId: string; readonly owner: boolean; readonly placementGeneration: number;
  readonly policyVersion: number; readonly readOnly: boolean;
}
export interface DriveBlob {
  spaceId: string; sha256: string; objectKey: string; bytes: number; storeChecksum: string | null;
  manifestSha256: string | null; verifiedAt: string;
}
export interface ChunkManifest {
  spaceId: string; sha256: string; objectKey: string; manifestSha256: string; chunkBytes: number; chunkCount: number;
}
declare const verified: unique symbol;
/**
 * Private capability issued by authorized ingestion. Check provenance at runtime
 * including space, placement, credential, target and bytes. Never deserialize this
 * from a wire object or derive it from knowledge of a digest.
 */
export interface VerifiedBlobRef {
  readonly [verified]: true; readonly sha256: string; readonly bytes: number; readonly mimeType: string;
}

export type NamedChild = Parent & { nameKey: string };
export type LockTarget = NodeRef | NamedChild;
export interface DriveLock {
  target: LockTarget; tokenDigest: string; credentialId: string; baseRevision: number | null; expiresAt: string;
}
export interface ScratchEntry extends NamedChild {
  credentialId: string; objectKey: string; bytes: number; expiresAt: string;
}
export interface DriveHistory<T extends DriveNode | DriveRoot> {
  snapshot: T; eventId: string; recordedAt: string;
}
export interface StoredVersion extends DriveVersion { sessionId: string | null }
export interface DriveReceiptKey { operation: DriveOperation; idempotencyKey: string }
export interface DriveIntent extends DriveReceiptKey {
  sourceCollectionId: string; destinationCollectionId: string | null; requestDigest: string;
}
/** Authority supplies receipt identity, commit and expiry times and the replay bit. */
export type DriveResult = Pick<DriveReceipt, 'collectionId' | 'nodeId' | 'beforeRevision' | 'revision' | 'version' | 'sha256'>;
export type NewDriveEvent = Omit<DriveEvent, 'committedAt'>;
export interface FeedEntry { position: number; event: DriveEvent }

/** Private session state. Never serialize provider or authorization fields to clients. */
export interface UploadSession extends Omit<UploadStatus, 'parts'> {
  principalId: string; credentialId: string; policyVersion: number; placementGeneration: number;
  stagingKey: string; providerUploadId: string | null; fence: number;
  idempotencyKey: string; requestDigest: string; lockDigest: string | null;
  attempts: number; failureCode: string | null; updatedAt: string;
  /** When the provider confirmed that nothing of the staging is left. An ended session with null is still to be cleaned. */
  cleanedAt: string | null;
}
export interface StoredPart extends UploadPart {
  sessionId: string; actualSha256: string | null; etag: string | null;
  attemptFence: number; state: 'writing' | 'accepted' | 'failed';
  /** Later than the deadline of the attempt and the time it has to clean up. */
  leaseUntil: string;
}
export interface PartCommand {
  collectionId: string; sessionId: string; part: UploadPart; body: ReadableStream<Uint8Array>; idempotencyKey: string;
}
export interface SessionRef { collectionId: string; sessionId: string }
export interface SessionMutation extends SessionRef { idempotencyKey: string; lockToken?: string }
export interface DriveUploads {
  /** Authorize, reserve immutable target and precondition, then stage outside the transaction. */
  open(a: VerifiedCredential, s: string, input: OpenUpload): Promise<UploadStatus>;
  status(a: VerifiedCredential, s: string, session: SessionRef): Promise<UploadStatus>;
  /** Out-of-order, exact length and digest. Identical accepted parts replay without replacing provider bytes. */
  part(a: VerifiedCredential, s: string, input: PartCommand): Promise<UploadPart>;
  /** Validate all parts, reauthorize, CAS once and enqueue verification with the new pending head. */
  complete(a: VerifiedCredential, s: string, input: SessionMutation): Promise<DriveReceipt>;
  /** Fence first, then abort provider work. Never undo a committed version. */
  abort(a: VerifiedCredential, s: string, input: SessionMutation): Promise<void>;
}
export interface DriveLocks {
  /** Exclusive depth zero. Return the raw token only to the successful acquiring caller. */
  acquire(a: VerifiedCredential, s: string, target: LockTarget, seconds?: number): Promise<{
    lockToken: string; expiresAt: string; baseRevision: number | null;
  }>;
  /** Extend the matching live lease. This does not change its base revision. Each save of the node under the lock does:
   * it moves the base to the new revision, so the revision returned here can be later than the one of acquire. */
  refresh(a: VerifiedCredential, s: string, target: LockTarget, lockToken: string, seconds?: number): Promise<{
    expiresAt: string; baseRevision: number | null;
  }>;
  /** Recover the granted CAS precondition only for the matching unexpired credential and token. */
  check(a: VerifiedCredential, s: string, target: LockTarget, lockToken: string): Promise<number | null>;
  release(a: VerifiedCredential, s: string, target: LockTarget, lockToken: string): Promise<void>;
}
/** Only ._* and .DS_Store, under ordinary parent grants and per-credential TTL and byte limits. */
export interface DriveScratch {
  get(a: VerifiedCredential, s: string, name: NamedChild, head?: boolean): Promise<{
    bytes: number; body?: ReadableStream<Uint8Array>;
  } | null>;
  put(a: VerifiedCredential, s: string, name: NamedChild, bytes: number, body: ReadableStream<Uint8Array>): Promise<void>;
  delete(a: VerifiedCredential, s: string, name: NamedChild): Promise<void>;
}
