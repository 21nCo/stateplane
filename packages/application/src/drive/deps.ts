import { driveBounds, grepBounds } from '@stateplane/contracts';
import type { DriveReceipt, VerifiedCredential } from '@stateplane/contracts';
import type { BlobStore } from '../host.js';
import type { DriveAccess, DriveAdmission, DriveScope } from './types.js';
import type { DriveStore, DriveHooks } from './port.js';
import type { DriveCommand } from './service.js';

export type Command = DriveCommand & { idempotencyKey: string };
export type MutationHandler<O extends Command['op']> =
  (a: VerifiedCredential, s: string, cmd: Extract<Command, { op: O }>) => Promise<DriveReceipt>;

export interface DriveMultipart {
  begin(key: string, contentType?: string): Promise<{ uploadId: string }>;
  putPart(key: string, uploadId: string, partNumber: number, body: ReadableStream<Uint8Array>,
    bytes: number): Promise<{ partNumber: number; etag: string }>;
  complete(key: string, uploadId: string, parts: readonly { partNumber: number; etag: string }[]): Promise<void>;
  /** Aborting an upload that is already gone succeeds. */
  abort(key: string, uploadId: string): Promise<void>;
}

export type DriveCursorPage =
  | { operation: 'roots'; collectionId: null; deleted: boolean }
  | { operation: 'list'; collectionId: string; parentId: string | null; deleted: boolean }
  | { operation: 'versions'; collectionId: string; nodeId: string }
  | { operation: 'changes'; collectionId: string };

export interface DriveCursors {
  seal(scope: DriveAdmission, page: DriveCursorPage, after: string): string;
  open(scope: DriveAdmission, page: DriveCursorPage, cursor: string): string;
}

export const defaultDriveBounds = Object.freeze({
  ...driveBounds, timeoutMs: 30_000, uploadBytes: 5 * 1024 ** 3, uploadTtlMs: 86_400_000,
  pendingTtlMs: 21_600_000,
  scratchBytes: 1_048_576, scratchTtlMs: 600_000
});
export type DriveBounds = Readonly<Record<keyof typeof defaultDriveBounds, number>>;
export type DriveGrepBounds = Readonly<Record<keyof typeof grepBounds, number>>;

export interface DriveDeps {
  readonly store: DriveStore;
  readonly cursors: DriveCursors;
  readonly blobs: BlobStore;
  readonly multipart: DriveMultipart;
  readonly now: () => number;
  readonly id: () => string;
  readonly token: () => string;
  readonly hooks: DriveHooks;
  readonly bounds: DriveBounds;
  readonly grepBounds: DriveGrepBounds;
  readonly deadline?: number;
  readonly signal?: AbortSignal;
  readonly verification?: {
    credential: VerifiedCredential; spaceId: string; collectionId: string; placementGeneration: number;
  };
}

export type DriveOptions = Pick<DriveDeps, 'blobs' | 'multipart'> &
  Partial<Pick<DriveDeps, 'now' | 'id' | 'token' | 'deadline' | 'signal' | 'verification'>> & {
    store: DriveStore;
    cursors?: DriveCursors;
    bounds?: Partial<DriveBounds>;
    grepBounds?: Partial<DriveGrepBounds>;
  };

export function driveScope(deps: DriveDeps, credential: VerifiedCredential, spaceId: string,
  access: readonly DriveAccess[], mode: DriveScope['mode']): DriveScope {
  return { credential, spaceId, access, mode, signal: deps.signal,
    deadline: Math.min(deps.deadline ?? Infinity, deps.now() + deps.bounds.timeoutMs) };
}
