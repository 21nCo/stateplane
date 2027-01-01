export type SpaceId = string & { readonly __spaceId: unique symbol };
export type CollectionId = string & { readonly __collectionId: unique symbol };
export type Revision = number & { readonly __revision: unique symbol };
const isSafeInteger = Number.isSafeInteger;
/** Validate a revision before it crosses an authority or worker boundary. */
export function parseRevision(value: unknown): Revision {
  if (typeof value !== 'number' || !isSafeInteger(value) || value < 1) {
    throw new RangeError('Revision must be a positive safe integer');
  }
  return value as Revision;
}
/** Delivery attempts are stored as a Postgres integer, so hints above this are forged. */
export const MAX_DELIVERY_ATTEMPT = 2_147_483_647;
export interface RecordRef { spaceId: SpaceId; collectionId: CollectionId; id: string; }
export type CollectionKind = 'records' | 'drive';
export type Capability = 'schema:write' | 'records:read' | 'records:write' | 'sources:read' | 'sources:write' | 'claims:read' | 'claims:write' | 'claims:review' | 'events:read' | 'export:read' | 'space:admin';
// A Record over the union fails to compile when a capability is added or removed without it.
const capabilityMembers: Record<Capability, true> = { 'records:read': true, 'records:write': true, 'events:read': true, 'schema:write': true,
  'sources:read': true, 'sources:write': true, 'claims:read': true, 'claims:write': true, 'claims:review': true, 'export:read': true, 'space:admin': true };
/** Every capability a collection grant can hold. */
export const capabilities: readonly Capability[] = Object.freeze(Object.keys(capabilityMembers) as Capability[]);
/** Wire defaults. A quota can reset, an oversized request must change. Never retry an unknown commit blindly. */
export const errorContracts = Object.freeze({
  INVALID_ARGUMENT: { status: 400, retryable: false },
  SCHEMA_INVALID: { status: 400, retryable: false },
  SCHEMA_UNSUPPORTED: { status: 400, retryable: false },
  SCHEMA_BREAKING: { status: 400, retryable: false },
  CURSOR_INVALID: { status: 400, retryable: false },
  UNAUTHENTICATED: { status: 401, retryable: false },
  FORBIDDEN: { status: 403, retryable: false },
  NOT_FOUND: { status: 404, retryable: false },
  SPACE_UNAVAILABLE: { status: 423, retryable: false },
  REVISION_CONFLICT: { status: 409, retryable: false },
  UNIQUE_CONFLICT: { status: 409, retryable: false },
  KEY_RESERVED: { status: 409, retryable: false },
  LINK_RESTRICTED: { status: 409, retryable: false },
  IDEMPOTENCY_MISMATCH: { status: 409, retryable: false },
  SCHEMA_CONFLICT: { status: 409, retryable: false },
  BATCH_CONFLICT: { status: 409, retryable: false },
  BATCH_CANCELLED: { status: 409, retryable: false },
  RECEIPT_EXPIRED: { status: 409, retryable: false },
  RECEIPT_PENDING: { status: 503, retryable: true },
  PROVIDER_UNAVAILABLE: { status: 503, retryable: true },
  BACKPRESSURE: { status: 503, retryable: true },
  RATE_LIMITED: { status: 429, retryable: true },
  COMMIT_OUTCOME_UNKNOWN: { status: 503, retryable: false },
  STALE_PLACEMENT: { status: 503, retryable: true },
  CONFLICT: { status: 409, retryable: false },
  ALREADY_EXISTS: { status: 409, retryable: false },
  LOCKED: { status: 423, retryable: false },
  SUBTREE_TOO_LARGE: { status: 409, retryable: false },
  VERSION_PENDING: { status: 409, retryable: true },
  VERSION_FAILED: { status: 409, retryable: false },
  DIGEST_MISMATCH: { status: 422, retryable: false },
  UPLOAD_EXPIRED: { status: 410, retryable: false },
  UPLOAD_INCOMPLETE: { status: 409, retryable: false },
  RANGE_NOT_SATISFIABLE: { status: 416, retryable: false }
} as const);
for (const entry of Object.values(errorContracts)) Object.freeze(entry);
export type StableErrorCode = keyof typeof errorContracts;
export interface ActorContext { principalId: string; credentialId: string; }
/** AuthFn proves the credential; Stateplane assigns the principal for agent keys. */
export type VerifiedCredential =
  | { credentialId: string; kind: 'session'; userPrincipalId: string }
  | { credentialId: string; kind: 'api-key'; userPrincipalId?: never };
export interface IdentityVerifier { verify(request: Request): Promise<VerifiedCredential | null>; }
/** The host owns bearer/cookie policy, CSRF and credential freshness. Never derive an agent principal from a key owner. */
export interface HostIdentity extends IdentityVerifier {
  /** Fresh expiry in Unix milliseconds, null for no expiry, false on denial. Provider failures fail closed. */
  currentUntil(credential: Pick<VerifiedCredential, 'kind' | 'credentialId'>, ownerId?: string): Promise<number | null | false>;
}
export interface Placement { cellId: string; storageTargetId: string; generation: number; }
export interface ProjectionStatus { state: 'pending' | 'current' | 'degraded'; generation: number; }

/** Decode the path once for HTTP dispatch and client retry decisions. */
export function parseV1Path(pathname:string):string[]|null {
  const parts=pathname.split('/').slice(1);
  if (parts[0]!=='v1') return null;
  const decoded:string[]=[];
  for (const part of parts.slice(1)) {
    try {
      // Preserve the router's escaped spelling for literal dot identifiers.
      if (part===';.' || part===';..') { decoded.push(part.slice(1)); continue; }
      const value=decodeURIComponent(part);
      if (!value || value==='.' || value==='..' || value.includes('\0') || value.length>512) return null;
      decoded.push(value);
    } catch { return null; }
  }
  return decoded;
}

/** Exact queries and counts, searches, context bundles and interactive aggregations are the safe POST operations to repeat. */
export function isSafeHttpRead(method:string,route:readonly string[]):boolean {
  if (method==='GET') return true;
  if (method!=='POST' || route[0]!=='spaces') return false;
  if (route.length===3) return route[2]==='search' || route[2]==='bundles';
  if (route.length===5) return route[2]==='collections' && route[4]==='aggregate';
  return route.length===6 && route[2]==='collections' && route[4]==='records' &&
    (route[5]==='query' || route[5]==='count');
}
export * from './analysis.js';
export * from './drive.js';
export * from './portability.js';

const normalize = String.prototype.normalize;
const slice = String.prototype.slice;
const exec = RegExp.prototype.exec;
const apply = Reflect.apply;
// v1 fixes the BMP White_Space set. String.trim would lose FEFF and retain 0085.
const keySpace = /[\t-\r\u0020\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]/u;
/** Common key spelling after scalar validation. Callers enforce nonempty and their own byte limit. */
export function normalizeKeyText(value: string): string {
  const text = apply(normalize, value, ['NFC']);
  let first = 0, end = text.length;
  while (first < end && apply(exec, keySpace, [text[first]])) first++;
  while (end > first && apply(exec, keySpace, [text[end - 1]])) end--;
  return apply(slice, text, [first, end]);
}
