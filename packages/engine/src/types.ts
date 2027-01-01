import type {
  Capability, CollectionId, CollectionKind, RecordRef, Revision, SpaceId, StableErrorCode, VerifiedCredential
} from '@stateplane/contracts';
export type { RecordRef } from '@stateplane/contracts';

/** Wire-neutral failures. Only current, authorized targets can disclose a conflicting revision. */
export interface EngineFailure extends Error { readonly code: StableErrorCode; readonly currentRevision?: number }

/** Every ref belongs to the admitted space. An explicit different space always fails closed. */
export interface CollectionRef { spaceId: SpaceId; collectionId: CollectionId }
export interface ScopeRef extends CollectionRef { capability: Capability }
/**
 * Host-generated after authentication and routing. The principal for a key
 * comes from its space binding. All version numbers are positive safe integers.
 * The absolute deadline is Unix milliseconds. For an archived (readOnly) space,
 * retry with mode 'replay', replayRecord and the original records:write grant.
 * Write admission rejects archived spaces before lookup. Replay never writes on a miss.
 */
export interface AdmittedScope {
  readonly spaceId: SpaceId;
  readonly credential: Readonly<VerifiedCredential>;
  readonly principalId: string;
  readonly policyVersion: number;
  readonly placementGeneration: number;
  readonly scopes: readonly Readonly<ScopeRef>[];
  readonly mode: 'read' | 'write' | 'replay';
  readonly deadline: number;
  readonly signal?: AbortSignal;
}
export interface PolicyFacts extends ScopeRef {
  kind: CollectionKind; owner: boolean; policyVersion: number; placementGeneration: number;
  spaceLifecycle: 'active' | 'readOnly'; collectionLifecycle: 'active' | 'readOnly';
  /** Earliest grant or credential expiry in Unix milliseconds. Null means no expiry. */
  currentUntil: number | null;
}
export type GrantChange = CollectionRef & { credentialId: string; expectedPolicyVersion: number } & (
  | { operation: 'grant'; capabilities: readonly Capability[]; expiresAt: string | null }
  | { operation: 'revoke' }
);

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
/** Validated v1 subset. The engine rejects unsupported keywords before storage. */
export interface SchemaNode {
  $schema?: string; type: string | string[]; properties?: Record<string, SchemaNode>;
  required?: string[]; additionalProperties?: false; items?: SchemaNode;
  minItems?: number; maxItems?: number; minLength?: number; maxLength?: number;
  minimum?: number; maximum?: number; enum?: Json[]; format?: 'date-time'; description?: string;
}
export interface CollectionDefinition {
  slug: string; version: number; schema: SchemaNode;
  unique: Array<{ name: string; paths: string[] }>;
  filterable: string[]; sortable: string[];
  lifecycle?: { field: string; initial: string[]; transitions: Record<string, string[]> };
}
export interface CollectionVersion extends CollectionRef {
  kind: 'records'; definition: CollectionDefinition; ready: readonly string[]; pending: readonly string[];
}
/** Null creates a new collection under owner authority. Revisions increment exactly once. */
export interface SchemaChange extends CollectionRef { expectedVersion: number | null; definition: CollectionDefinition }

export type RecordMutation = 'create' | 'replace' | 'patch' | 'delete';
export interface ScopedKey extends CollectionRef { mode: 'generated' | 'external'; normalizedKey: string }
export interface RecordState {
  ref: RecordRef; revision: Revision; schemaVersion: number; canonicalData: string;
  keyMode: ScopedKey['mode']; normalizedKey: string; tombstone: boolean;
}
export type IndexValue =
  | { field: string; kind: 'null' | 'missing' }
  | { field: string; kind: 'string' | 'date-time'; value: string }
  | { field: string; kind: 'number'; value: number }
  | { field: string; kind: 'boolean'; value: boolean };
export interface UniqueValue { name: string; encodedValue: string }
/** Full validated post-image, even for patch. Only a create may choose the external namespace. */
export type RecordChange = CollectionRef & { expectedSchemaVersion: number } & (
  | { operation: 'create'; normalizedExternalKey?: string; canonicalData: string; indexes: readonly IndexValue[] }
  | { operation: 'replace' | 'patch'; recordId: string; expectedRevision: Revision;
      canonicalData: string; indexes: readonly IndexValue[] }
  | { operation: 'delete'; recordId: string; expectedRevision: Revision }
);
export type ReservationChange = { ref: RecordRef; revision: Revision } & (
  | { mode: 'replace'; unique: readonly UniqueValue[] }
  | { mode: 'retain' }
);
/** Space and credential come from the transaction. Collection is deliberately outside the identity. */
export interface ReceiptKey { operation: RecordMutation | `batch:${RecordMutation}`; idempotencyKey: string }
export interface Receipt {
  contractVersion: '1'; receiptId: string; spaceId: SpaceId; ref: { kind: 'record'; id: string };
  operation: RecordMutation; beforeRevision: number | null; revision: number; schemaVersion: number;
  committedAt: string; expiresAt: string; projection: { generation: number; state: 'pending' }; replayed: boolean;
}
/** Returns a detached snapshot after transaction() resolves. Throws RECEIPT_PENDING otherwise, forever on rollback. */
export interface ReceiptHandle { committed(): Receipt }
export type ReceiptReservation =
  | { state: 'new' }
  | { state: 'replay'; collectionId: CollectionId; requestDigest: string; receipt: ReceiptHandle };
/** Digest covers the canonical validated request and target, excluding the authority's current schema version. */
export interface CommittedChange { key: ReceiptKey; requestDigest: string; ref: RecordRef; revision: Revision }

type Scalar = string | number | boolean;
export type ScalarPredicate =
  | { field: string; kind: 'null'; operator: 'isNull' }
  | { field: string; kind: 'string' | 'date-time' | 'number' | 'boolean';
      operator: 'eq' | 'lt' | 'lte' | 'gt' | 'gte'; value: Scalar }
  | { field: string; kind: 'string' | 'date-time' | 'number' | 'boolean'; operator: 'in'; value: readonly Scalar[] };
export interface RecordSort { field: string; direction: 'asc' | 'desc' }
export interface RecordFilter extends CollectionRef { predicates: readonly ScalarPredicate[]; sort?: RecordSort }
export interface RecordQuery extends RecordFilter { limit: number; cursor?: string }
export interface RecordPage { records: RecordState[]; nextCursor: string | null; schemaVersion: number }
export interface EventQuery extends CollectionRef { limit: number; cursor?: string }
export interface RecordEvent {
  eventId: string; recordId: string; revision: Revision; operation: RecordMutation; schemaVersion: number; committedAt: string;
}
export interface EventPage { events: RecordEvent[]; nextCursor: string | null }
export interface ProjectionState {
  generation: number; revision: Revision; state: 'pending' | 'current' | 'degraded'; failureCode: string | null;
}

export interface SourceRef extends CollectionRef { sourceId: string }
export interface SourceState extends SourceRef {
  locator: string | null; createdBy: string; createdAt: string;
  original: { referenceOnly: boolean; sha256: string | null; byteSize: number | null; mimeType: string | null;
    capturedAt: string; observedAt: string };
}
export interface ExtractionState extends SourceRef {
  version: number; previousVersion: number | null; latestVersion: number; sourceSha256: string;
  parser: string; parserVersion: string; content: string; createdAt: string;
  sourceOffsets: Array<{ start: number; end: number; sourceStart: number; sourceEnd: number }>;
}
export interface ClaimRef extends CollectionRef { claimId: string }
/** Either the source alone or a half-open Unicode code point range of an immutable extraction. */
export interface Citation {
  collectionId: CollectionId; sourceId: string; extractionVersion: number | null; start: number | null; end: number | null;
}
export interface Assertion {
  statement: string; attributedTo: string; observedAt: string | null; validFrom: string | null; validUntil: string | null;
  evidence: readonly Citation[];
}
export type ReviewStatus = 'unreviewed' | 'accepted' | 'rejected';
export interface ClaimState extends ClaimRef, Assertion {
  revision: Revision; latestRevision: Revision; previousRevision: Revision | null;
  review: { status: ReviewStatus; reviewedBy: string | null; reviewedAt: string | null };
  createdBy: string; recordedBy: string | null; createdAt: string; committedAt: string; replayed: boolean;
}
export interface ClaimDeletion extends ClaimRef { revision: Revision; deletedAt: string; replayed: boolean }
export type ClaimChange =
  | (CollectionRef & Assertion & { operation: 'create'; idempotencyKey: string; requestDigest: string })
  | (ClaimRef & { baseRevision: Revision } & (
    | (Assertion & { operation: 'revise' })
    | { operation: 'review'; status: Exclude<ReviewStatus, 'unreviewed'> }
    | { operation: 'delete' }
  ));
export interface ClaimQuery extends CollectionRef {
  citing?: SourceRef; status?: ReviewStatus; after?: string; limit: number;
}
export interface ClaimPage { claims: ClaimState[]; next: string | null }

export interface EndpointRef extends CollectionRef { kind: 'record' | 'source' | 'claim'; id: string }
export interface EndpointState extends EndpointRef { revision: Revision | null }
export interface LinkRef extends CollectionRef { linkId: string }
export interface LinkDefinition { type: string; policy: 'restrict' | 'detach'; from: EndpointRef; to: EndpointRef }
export interface LinkState extends LinkRef, LinkDefinition {
  revision: Revision; deleted: boolean; createdAt: string; deletedAt: string | null; replayed: boolean;
}
export type LinkChange =
  | (CollectionRef & LinkDefinition & { operation: 'create'; idempotencyKey: string; requestDigest: string })
  | (LinkRef & { operation: 'delete'; expectedRevision: Revision })
  | { operation: 'deleteEndpoint'; endpoint: EndpointRef };
export interface LinkQuery extends CollectionRef { endpoint?: EndpointRef; after?: string; limit: number }
export interface LinkPage { links: LinkState[]; next: string | null }
