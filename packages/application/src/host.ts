import type { StableErrorCode, VerifiedCredential } from '@stateplane/contracts';
import type { BlobBody as WholeBody, BlobStore as WholeStore } from './blobs.js';
import type { DriveServices } from './drive/service.js';
import type { StateplaneServices } from './services.js';

/** The host owns bearer/cookie policy, CSRF and credential freshness. Never derive an agent principal from a key owner. */
export interface HostIdentity {
  verify(request: Request): Promise<VerifiedCredential | null>;
  /** Fresh expiry in Unix milliseconds, null for no expiry, false on denial. Provider failures fail closed. */
  currentUntil(credential: VerifiedCredential, ownerId?: string): Promise<number | null | false>;
}
export type LedgerServices = Pick<StateplaneServices, 'collections' | 'records' | 'events' | 'sources' | 'claims' | 'links'> &
  Partial<Pick<StateplaneServices, 'spaces' | 'agents' | 'batches' | 'retrieval'>>;
export type AnalysisServices = StateplaneServices['analysis'];
/** Register only installed services, including in discovery and tool lists. */
export interface HostServices {
  ledger: LedgerServices;
  drive?: DriveServices;
  analysis?: AnalysisServices;
}
/** Prefix precedes /v1, empty by default. Require an exact segment boundary, no origin, dot segments or trailing slash. */
export interface HttpMountOptions { prefix?: string }
/** Same normalized prefix as HTTP. Keep it on the configured origin for dispatch and strip it for retry classification. */
export interface CliMountOptions { basePath?: string }

/** Independent of retry safety. Aggregations consume the write quota. */
export type RateClass = 'read' | 'write';
export interface RequestLimits {
  /** Charge only a host-trusted address, before authentication. */
  address(address: string): Promise<void>;
  /** Charge the verified credential and class before any application effect. Denial throws RATE_LIMITED. */
  credential(credential: VerifiedCredential, rate: RateClass): Promise<void>;
}
/** Only bounded labels and route templates. Never log raw paths, arguments, credentials, addresses or provider messages. */
export interface RequestObservation {
  readonly requestId: string;
  route(method: string, template: string): void;
  duration(component: 'http' | 'mcp' | 'dav' | 'database' | 'provider', elapsedMs: number): void;
  /** Only the outer host completes the request, once, including denial, cancellation and timeout. */
  finish(status: number, code?: StableErrorCode): void;
}
export interface RequestContext {
  readonly observation: RequestObservation;
  readonly limits: RequestLimits;
  /** Unix milliseconds. All inner operations share the same budget and cancellation. */
  readonly deadline: number;
  readonly signal: AbortSignal;
}

export interface ByteRange { start: number; endInclusive: number }
/** bytes and sha256 always describe the entire object. returnedBytes is the exact length of body. */
export interface BlobBody extends WholeBody { returnedBytes: number }
export interface BlobStore extends WholeStore {
  /** Range is resolved, inclusive and in bounds. Never silently return the full body for a partial request. */
  get(key: string, range?: ByteRange): Promise<BlobBody | null>;
}

export type Job =
  | { name: 'record.project'; eventId: string }
  | { name: 'drive.verify'; sessionId: string }
  | { name: 'drive.changed'; eventId: string };
/** Bound to the caller's open transaction only. Capture space, target, generation and applicable
 * attempt fence in trusted delivery metadata. Commit intent with domain facts, discard on rollback.
 * Consumers recheck generation and fence, tolerating duplicate delivery. */
export interface JobPort { enqueue(job: Job): Promise<void> }
