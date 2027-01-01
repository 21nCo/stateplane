export type FileCapability = 'files:read' | 'files:write' | 'files:admin';
const MiB = 1_048_576;
/** Byte counts use UTF-8 for text. Upload and scan budgets are initial ceilings subject to host qualification. */
export const driveBounds = Object.freeze({
  nameBytes: 255, depth: 64, pathBytes: 4_096, subtreeNodes: 2_000,
  wholeFileBytes: 25 * MiB, partBytes: 16 * MiB, minPartBytes: 5 * MiB, maxParts: 10_000,
  chunkBytes: MiB, mcpRequestBytes: 4 * MiB, mcpContentBytes: 2 * MiB, lockSeconds: 600
});
/** Charge skipped files against the scan limit. Stop at the first exhausted budget and report incomplete. */
export const grepBounds = Object.freeze({
  fileBytes: 5 * MiB, files: 100, bytes: 25 * MiB, matches: 100, patternBytes: 1_024,
  excerptBytes: 512, timeoutMs: 5_000
});

export interface NodeRef { collectionId: string; nodeId: string }
export interface Parent { collectionId: string; parentId: string | null }
export interface Page<T> { items: T[]; nextCursor: string | null }
export interface DriveRoot {
  collectionId: string; name: string; revision: number; reserved: boolean;
  createdAt: string; updatedAt: string; deletedAt: string | null;
}
/**
 * File metadata describes headVersion, including a pending or failed upload.
 * Ordinary content reads select verifiedVersion. Folders have null versions,
 * digest, size and MIME type. Timestamps are UTC ISO strings throughout.
 */
export interface DriveNode extends NodeRef {
  parentId: string | null; name: string; kind: 'file' | 'folder'; revision: number;
  headVersion: number | null; verifiedVersion: number | null;
  sha256: string | null; bytes: number | null; mimeType: string | null;
  state: 'folder' | DriveVersion['state'];
  createdAt: string; updatedAt: string; deletedAt: string | null;
}
export interface DriveVersion extends NodeRef {
  version: number; sha256: string; bytes: number; mimeType: string;
  state: 'pending' | 'verified' | 'failed'; createdBy: string; createdAt: string; verifiedAt: string | null;
}
export type DriveOperation = 'create_root' | 'rename_root' | 'delete_root' | 'restore_root' |
  'mkdir' | 'create' | 'write' | 'rename' | 'delete' | 'restore' | 'move' | 'copy' | 'verify' | 'fail';
/** The result identifies the destination for move/copy. A null nodeId denotes the collection root. */
export interface DriveReceipt {
  contractVersion: '1'; receiptId: string; spaceId: string; operation: DriveOperation;
  collectionId: string; nodeId: string | null; beforeRevision: number | null; revision: number;
  version: number | null; sha256: string | null; committedAt: string; expiresAt: string; replayed: boolean;
}
/** One local tree change. A crossing yields separate events with no reference to the opposite collection. */
export interface DriveEvent {
  eventId: string; collectionId: string; nodeId: string | null; operation: DriveOperation; revision: number;
  oldParentId: string | null; newParentId: string | null; oldName: string | null; newName: string | null;
  committedAt: string;
}
/** A signed resume point is returned even when the feed is empty. */
export interface DriveChanges { events: DriveEvent[]; nextCursor: string }

/** The target and precondition remain fixed from open through completion. */
export type UploadTarget = { parentId: string | null; name: string; nodeId?: never; expectedRevision?: never }
  | { nodeId: string; expectedRevision: number; parentId?: never; name?: never };
export interface OpenUpload {
  collectionId: string; target: UploadTarget; bytes: number; sha256: string; mimeType: string;
  partBytes?: number; idempotencyKey: string; lockToken?: string;
}
export interface UploadPart { partNumber: number; bytes: number; sha256: string }
export type UploadState = 'opening' | 'open' | 'completing' | 'pending' | 'verified' | 'failed' | 'aborted' | 'expired';
/** One-based parts in ascending order, previously accepted parts only. Provider IDs and staging keys stay private. */
export interface UploadStatus {
  sessionId: string; collectionId: string; target: UploadTarget; state: UploadState; expiresAt: string;
  bytes: number; sha256: string; mimeType: string; partBytes: number; partCount: number; parts: UploadPart[];
  result: (NodeRef & { version: number }) | null;
}

export interface GrepRequest extends Parent {
  pattern: string; mode: 'literal' | 'regex'; multiline?: boolean;
  /** Fold case for ASCII letters A–Z only. */
  ignoreCase?: boolean;
}
/** Paths are collection-relative, lines one-based. Scan verified UTF-8 text/*, application/json and application/xml. */
export interface GrepMatch extends NodeRef { path: string; line: number; excerpt: string; version: number }
/** Matches and skipped count only files confirmed at the end. Without that check both are empty and complete is false. */
export interface GrepResult { matches: GrepMatch[]; skipped: number; complete: boolean }
