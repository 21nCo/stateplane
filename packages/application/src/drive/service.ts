import type {
  DriveChanges, DriveNode, DriveReceipt, DriveRoot, DriveVersion, GrepRequest, GrepResult,
  NodeRef, Page, Parent, UploadTarget, VerifiedCredential
} from '@stateplane/contracts';
import type { AuthorizedContent, DriveLocks, DriveScratch, DriveUploads, ReadOptions, VerifiedBlobRef } from './types.js';

export interface Mutation { idempotencyKey: string; expectedRevision: number; lockToken?: string }
export type RootCommand =
  | { op: 'create_root'; name: string; idempotencyKey: string }
  | ({ collectionId: string } & Mutation & (
    | { op: 'rename_root'; name: string }
    | { op: 'delete_root' | 'restore_root' }
  ));
/** The source and destination preconditions are independent. Omit overwrite for create-only semantics. */
export type DriveCommand =
  | ({ op: 'mkdir'; name: string; lockToken?: string } & Parent)
  | ({ op: 'create'; name: string; blob: VerifiedBlobRef; lockToken?: string } & Parent)
  | ({ op: 'write'; blob: VerifiedBlobRef } & NodeRef & Mutation)
  | ({ op: 'rename'; name: string } & NodeRef & Mutation)
  | ({ op: 'delete' | 'restore' } & NodeRef & Mutation)
  | ({ op: 'move' | 'copy'; to: Parent; name: string; destinationLockToken?: string;
       overwrite?: { nodeId: string; expectedRevision: number } } & NodeRef & Mutation);
export interface WholeFileCommand {
  collectionId: string; target: UploadTarget; bytes: number; mimeType: string; sha256?: string;
  body: ReadableStream<Uint8Array> | Uint8Array; idempotencyKey: string; lockToken?: string;
}

/** All selectors are untrusted. Use the authenticated space binding on every entry, including replay. */
export interface DriveServices {
  /** Visible roots only. Include the reserved root only for its owner. Deleted pages require restore authority. */
  roots(a: VerifiedCredential, s: string, cursor?: string, deleted?: boolean): Promise<Page<DriveRoot>>;
  /** Owner creates. Require files:admin for management. Never mutate the reserved root. */
  driveRoots(a: VerifiedCredential, s: string, command: RootCommand): Promise<DriveReceipt>;
  /** Normalized byte order. Deleted mode lists restorable direct tombstones under a live parent. */
  list(a: VerifiedCredential, s: string, p: Parent, cursor?: string, deleted?: boolean): Promise<Page<DriveNode>>;
  stat(a: VerifiedCredential, s: string, n: NodeRef): Promise<DriveNode>;
  resolve(a: VerifiedCredential, s: string, c: string, path: string[]): Promise<DriveNode>;
  /** Trusted command after validation. Create and mkdir require absence. Existing nodes always require CAS.
   * Require files:write on both ends of moves, also files:read at the source when a move
   * crosses collections, and files:read at copy source plus files:write at destination.
   * Check destination identity, CAS and locks atomically before any overwrite. */
  mutate(a: VerifiedCredential, s: string, cmd: DriveCommand & { idempotencyKey: string }): Promise<DriveReceipt>;
  /** Transport entry for bounded bytes. Authorize before ingestion, verify and mint the private ref,
   * then call mutate under fresh authority. The request digest includes actual content identity. */
  write(a: VerifiedCredential, s: string, input: WholeFileCommand): Promise<DriveReceipt>;
  /** Default to verifiedVersion. If none exists, report the head's VERSION_PENDING or VERSION_FAILED.
   * Explicit versions never fall back. Malformed/multi-range or stale If-Range gives 200.
   * Verify covering chunks before release, trim to the range and verify whole reads at EOF. */
  read(a: VerifiedCredential, s: string, n: NodeRef, options: ReadOptions): Promise<AuthorizedContent>;
  versions(a: VerifiedCredential, s: string, n: NodeRef, cursor?: string): Promise<Page<DriveVersion>>;
  /** Return an authenticated resume cursor on every poll, including empty pages. */
  changes(a: VerifiedCredential, s: string, c: string, cursor?: string): Promise<DriveChanges>;
  /** Scan authorized verified content under grepBounds. Regex must be linear-time and Worker compatible. */
  grep(a: VerifiedCredential, s: string, input: GrepRequest): Promise<GrepResult>;
  readonly driveUploads: DriveUploads;
  readonly driveLocks: DriveLocks;
  readonly scratch: DriveScratch;
}
