import { sha256Hex, type Revision } from '@stateplane/contracts';
import type { RuleScope } from './collections.js';
import { EngineError, invalid } from './errors.js';
import { append, apply, isFiniteNumber, isSafeInteger, mapForEach, setAdd, setForEach, setHas, utf8Bytes } from './intrinsics.js';
import { canonical, externalKey, includes as arrayHas, MAX_INDEX_PART_BYTES, MAX_INDEX_VALUE_BYTES, MAX_JSON_BYTES,
  plainJson, scalarString as unicodeString, utcInstant, type ProxyDetector } from './schema.js';
import type { IndexValue, Json, Receipt, RecordMutation, UniqueValue } from './types.js';

export interface ValidatedChange {
  operation: RecordMutation; idempotencyKey: string;
  /** SHA-256 of the validated canonical request, excluding the current schema version. */
  requestDigest: string;
  recordId?: string; expectedRevision?: Revision; expectedSchemaVersion?: number;
  /** Canonical UTF-8 JSON object; omitted on delete. */
  canonicalData?: string; normalizedExternalKey?: string;
  /** Complete derived sets are required for replace and patch, including empty arrays. */
  unique?: readonly UniqueValue[]; indexes?: readonly IndexValue[];
}

export const MAX_SCOPE_ID_BYTES = 512;
export const MAX_PAGE = 100;
export const MAX_PAGE_BYTES = 2_097_152;
export const MAX_BATCH_ITEMS = 20;
export const MAX_PREDICATES = 16;
export const MAX_IN_VALUES = 16;
export const MAX_PREDICATE_BYTES = 32_768;
type SortValueKind = 'string' | 'number' | 'boolean' | 'date-time';
type ReceiptExposure = Pick<Receipt, 'committedAt' | 'expiresAt'>;
const validDigest = /^[0-9a-f]{64}$/;
const nativeStringIncludes = String.prototype.includes;
export const mapValues=<T>(source:Map<string,T>):T[]=>{
  const values:T[]=[];
  mapForEach(source,(value:T)=>append(values,value));
  return values;
};
export const setValues=<T>(source:Set<T>):T[]=>{
  const values:T[]=[];
  setForEach(source,(value:T)=>append(values,value));
  return values;
};
/** Find a JSON string containing U+0000 before choosing a projection. */
export function containsNul(value: Json): boolean {
  if (typeof value==='string') return apply(nativeStringIncludes,value,['\0']) as boolean;
  if (value===null || typeof value!=='object') return false;
  const keys=Object.keys(value);
  for (let i=0;i<keys.length;i++) if (containsNul((value as Record<string,Json>)[keys[i]])) return true; // NOSONAR -- own-slot scan avoids replaced array iterators
  return false;
}
/** Omit a derived representation when its text format cannot carry a NUL scalar. */
export function nulFreeProjection(canonicalData: string): string | null {
  return apply(nativeStringIncludes, canonicalData, ['\\u0000']) && containsNul(JSON.parse(canonicalData)) ? null : canonicalData;
}

export const scopeIds = (scope: Pick<RuleScope, 'spaceId' | 'collectionId'>) => [scope.spaceId, scope.collectionId];
export function batchKey(scope: RuleScope, operationKey: string, allowRead = false): string[] {
  if (scope.capability !== 'records:write' && !(allowRead && scope.capability === 'records:read')) throw new EngineError('FORBIDDEN');
  if (!identifier(operationKey) || utf8Bytes(operationKey) > MAX_INDEX_PART_BYTES) invalid();
  return [scope.spaceId, scope.collectionId, scope.credentialId, operationKey];
}

export const validScope=(scope:RuleScope):boolean =>
  identifier(scope.spaceId) && utf8Bytes(scope.spaceId)<=MAX_SCOPE_ID_BYTES &&
  identifier(scope.collectionId) && utf8Bytes(scope.collectionId)<=MAX_INDEX_PART_BYTES &&
  identifier(scope.principalId) && utf8Bytes(scope.principalId)<=MAX_SCOPE_ID_BYTES &&
  identifier(scope.credentialId) && utf8Bytes(scope.credentialId)<=MAX_SCOPE_ID_BYTES &&
  isSafeInteger(scope.policyVersion) && scope.policyVersion>0 &&
  isSafeInteger(scope.placementGeneration) && scope.placementGeneration>0;
/** Detach nested receipt fields before exposing them to callers. */
export function copyReceipt(receipt: Receipt, replayed = receipt.replayed): Receipt {
  return { ...receipt, ref: { ...receipt.ref }, projection: { ...receipt.projection }, replayed };
}
/** Delay receipt timestamps until the surrounding transaction commits. */
export function pendingReceiptWithExposure(receipt: Receipt, exposure: ReceiptExposure, replayed = receipt.replayed): Receipt {
  const result = copyReceipt(receipt, replayed);
  for (const field of ['committedAt', 'expiresAt'] as const) {
    Object.defineProperty(result, field, { enumerable: true,
      /** Refuse to expose receipt timestamps until COMMIT succeeds. */
      get() {
        if (!exposure.committedAt) throw new EngineError('RECEIPT_PENDING', 'Receipt has not committed');
        return exposure[field];
      } });
  }
  return result;
}
/** Reject malformed Unicode before key and predicate admission. */
export function validUnicode(value: string): boolean {
  return unicodeString(value);
}
/** Require a nonempty well-formed string for scoped identifiers. */
export function identifier(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && validUnicode(value);
}
/** Allow empty but well-formed indexed string values. */
export function valueString(value: unknown): value is string {
  return typeof value === 'string' && validUnicode(value);
}

/** Admit serialized JSON only. Never stringify caller-owned objects or proxies. */
export function canonicalJsonObject(serialized: string): string {
  if (typeof serialized !== 'string' || utf8Bytes(serialized) > MAX_JSON_BYTES) throw new EngineError('SCHEMA_INVALID');
  let parsed: unknown;
  try { parsed = JSON.parse(serialized); } catch { throw new EngineError('SCHEMA_INVALID'); }
  if (parsed === null || Array.isArray(parsed) || typeof parsed !== 'object') throw new EngineError('SCHEMA_INVALID');
  plainJson(parsed);
  const result = canonical(parsed as Json);
  if (result !== serialized || utf8Bytes(result) > MAX_JSON_BYTES) throw new EngineError('SCHEMA_INVALID', 'JSON must be canonical and within the byte limit');
  return result;
}

export function validateChangeShape(change: ValidatedChange): void {
  if (!arrayHas(['create','replace','patch','delete'],change.operation) || !identifier(change.idempotencyKey) || utf8Bytes(change.idempotencyKey)>MAX_INDEX_PART_BYTES
    || typeof change.requestDigest !== 'string' || !validDigest.test(change.requestDigest)) throw new EngineError('INVALID_ARGUMENT');
  if (change.operation === 'create') {
    if (change.recordId !== undefined || change.expectedRevision !== undefined) throw new EngineError('INVALID_ARGUMENT');
  } else if (!identifier(change.recordId) || change.expectedRevision === undefined) throw new EngineError('INVALID_ARGUMENT');
  if (change.normalizedExternalKey !== undefined && (change.operation !== 'create' || !identifier(change.normalizedExternalKey) || utf8Bytes(change.normalizedExternalKey)>MAX_INDEX_PART_BYTES)) throw new EngineError('INVALID_ARGUMENT');
  if (change.expectedRevision !== undefined && (!isSafeInteger(change.expectedRevision) || change.expectedRevision < 1)) invalid();
  if (change.expectedSchemaVersion !== undefined && (!isSafeInteger(change.expectedSchemaVersion) || change.expectedSchemaVersion < 1)) throw new EngineError('INVALID_ARGUMENT');
  if (change.operation === 'delete' && (change.canonicalData !== undefined || change.unique?.length || change.indexes?.length)) throw new EngineError('INVALID_ARGUMENT');
  if ((change.operation === 'replace' || change.operation === 'patch') && (!change.unique || !change.indexes)) throw new EngineError('INVALID_ARGUMENT');
}

/** Copy and bound low-level unique reservations before the first await. */
export function snapshotUnique(source: readonly UniqueValue[] | undefined): readonly UniqueValue[] | undefined {
  if (source === undefined) return undefined;
  if (!Array.isArray(source)) throw new EngineError('INVALID_ARGUMENT');
  const seen = new Set<string>();
  const values: UniqueValue[] = [];
  for (let i = 0; i < source.length; i++) {
    const entry = source[i];
    if (!entry || !identifier(entry.name) || !identifier(entry.encodedValue) || utf8Bytes(entry.name)>MAX_INDEX_PART_BYTES || utf8Bytes(entry.encodedValue)>MAX_INDEX_VALUE_BYTES) throw new EngineError('INVALID_ARGUMENT');
    const key = JSON.stringify([entry.name, entry.encodedValue]);
    if (setHas(seen,key)) throw new EngineError('INVALID_ARGUMENT');
    setAdd(seen,key);
    append(values,Object.freeze({ name: entry.name, encodedValue: entry.encodedValue }));
  }
  return Object.freeze(values);
}

/** Copy typed index values before any caller-owned object can change. */
export function snapshotIndexes(source: readonly IndexValue[] | undefined): readonly IndexValue[] | undefined {
  if (source === undefined) return undefined;
  if (!Array.isArray(source)) throw new EngineError('INVALID_ARGUMENT');
  const seen = new Set<string>();
  const values: IndexValue[] = [];
  for (let i = 0; i < source.length; i++) {
    const entry = source[i];
    if (!entry || !identifier(entry.field) || utf8Bytes(entry.field)>MAX_INDEX_PART_BYTES || setHas(seen,entry.field)) throw new EngineError('INVALID_ARGUMENT');
    setAdd(seen,entry.field);
    validateIndexValue(entry);
    append(values,Object.freeze({ ...entry }));
  }
  return Object.freeze(values);
}
/** Enforce the bounded scalar representation for each stored index kind. */
export function validateIndexValue(entry:IndexValue):void {
  const value = 'value' in entry ? entry.value : null;
  if ((entry.kind === 'number' && (typeof value !== 'number' || !isFiniteNumber(value)))
    || (entry.kind === 'string' && (!valueString(value) || utf8Bytes(value)>MAX_INDEX_VALUE_BYTES))
    || (entry.kind === 'date-time' && (!identifier(value) || utf8Bytes(value)>MAX_INDEX_VALUE_BYTES))
    || (entry.kind === 'boolean' && typeof value !== 'boolean')
    || (arrayHas(['null','missing'],entry.kind) && value !== null && value !== undefined)
    || !arrayHas(['missing','null','string','date-time','number','boolean'],entry.kind)) throw new EngineError('INVALID_ARGUMENT');
}

/** Reconstruct a declared projection from canonical bytes, including absence. */
export function indexForDeclaration(data:Record<string,Json>,field:string,
  kind:SortValueKind):IndexValue {
  const value=Object.hasOwn(data,field) ? data[field] : undefined;
  if (value===undefined) return {field,kind:'missing'};
  if (value===null) return {field,kind:'null'};
  if (kind==='string' && typeof value==='string') return {field,kind,value};
  if (kind==='date-time' && typeof value==='string') return {field,kind,value:utcInstant(value)};
  if (kind==='number' && typeof value==='number' && isFiniteNumber(value)) return {field,kind,value};
  if (kind==='boolean' && typeof value==='boolean') return {field,kind,value};
  throw new EngineError('SCHEMA_INVALID','Indexed value does not match its declaration');
}

/** Freeze a bounded batch manifest before the first asynchronous admission. */
export function snapshotBatchManifest(operationKey:string,requests:readonly string[],retryFailed:boolean,detectProxy?:ProxyDetector):string[] {
  if (detectProxy?.(requests)) invalid();
  if (!Array.isArray(requests) || Object.getPrototypeOf(requests)!==Array.prototype ||
    requests.length<1 ||
    typeof operationKey!=='string' || !unicodeString(operationKey) || !operationKey ||
    utf8Bytes(operationKey)>MAX_INDEX_PART_BYTES || typeof retryFailed!=='boolean')
    throw new EngineError('INVALID_ARGUMENT');
  if (requests.length>MAX_BATCH_ITEMS) throw new EngineError('INVALID_ARGUMENT','Batch item count limit exceeded');
  if (Reflect.ownKeys(requests).length!==requests.length+1) throw new EngineError('INVALID_ARGUMENT');
  const fixed:string[]=[];
  let total=0;
  for (let i=0;i<requests.length;i++) {
    const item=Object.getOwnPropertyDescriptor(requests,i)?.value;
    if (!unicodeString(item)) throw new EngineError('INVALID_ARGUMENT');
    total+=utf8Bytes(item);
    if (total>MAX_PAGE_BYTES || utf8Bytes(item)>MAX_JSON_BYTES)
      throw new EngineError('INVALID_ARGUMENT','Batch byte budget exceeded');
    append(fixed,item);
  }
  return fixed;
}

export function snapshotChange(source: ValidatedChange): Readonly<ValidatedChange> {
  if (!source || typeof source !== 'object') throw new EngineError('INVALID_ARGUMENT');
  const change: ValidatedChange = {
    operation: source.operation, idempotencyKey: source.idempotencyKey, requestDigest: source.requestDigest,
    recordId: source.recordId, expectedRevision: source.expectedRevision,
    expectedSchemaVersion: source.expectedSchemaVersion, canonicalData: source.canonicalData,
    normalizedExternalKey: source.normalizedExternalKey === undefined ? undefined : externalKey(source.normalizedExternalKey),
    unique: snapshotUnique(source.unique), indexes: snapshotIndexes(source.indexes)
  };
  validateChangeShape(change);
  return Object.freeze(change);
}

/** Derive a batch-only receipt key from a stored item and its ledger identity. */
export async function batchItemRequest(text:string,key:Json[],ordinal:number):Promise<string> {
  let request:Record<string,unknown>;
  try {
    const parsed=JSON.parse(text);
    if (!parsed || typeof parsed!=='object' || Array.isArray(parsed) || Object.hasOwn(parsed,'idempotencyKey'))
      throw new Error('invalid batch item');
    request=parsed;
  } catch { throw new EngineError('INVALID_ARGUMENT','Malformed batch item'); }
  const itemDigest=await sha256Hex(canonical(key)+`:${ordinal}`);
  return JSON.stringify({...request,idempotencyKey:`b_${itemDigest}`});
}
