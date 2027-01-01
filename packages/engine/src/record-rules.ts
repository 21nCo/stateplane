import { parseRevision, type Revision } from '@stateplane/contracts';
import type { RuleScope } from './collections.js';
import { EngineError, invalid } from './errors.js';
import { isSafeInteger, setAdd, setHas, utf8Bytes } from './intrinsics.js';
import { canonical, derivedParsedValues, externalKey, fingerprint, includes as arrayHas, MAX_INDEX_PART_BYTES,
  MAX_JSON_BYTES, plainJson, scalarString as unicodeString, validateParsedValue, type ProxyDetector } from './schema.js';
import type { CollectionDefinition, Json, RecordMutation, RecordState, ScopedKey } from './types.js';
import { canonicalJsonObject, identifier } from './validation.js';

/** Detach a payload member while deferring invalid JSON until after authorization. */
export function snapshotPayload(value:unknown,key:string,detectProxy?:ProxyDetector):unknown {
  try {
    plainJson(value,'SCHEMA_INVALID',0,new Set<object>(),detectProxy);
    return JSON.parse(canonical(value as Json));
  } catch {
    // Keep an invalid object-shaped patch as invalid JSON so payload
    // validation, after authorization and replay lookup, reports
    // SCHEMA_INVALID. Preserve a non-object set for shape validation.
    return key==='set' && objectShaped(value)
      ? Object.defineProperty(Object.create(null),'invalid',{value:undefined,enumerable:true})
      : undefined;
  }
}
/** A live proxy counts by its target, as in Postgres. A revoked one has no shape and makes isArray throw. */
function objectShaped(value:unknown):boolean {
  try { return value !== null && typeof value==='object' && !Array.isArray(value); } catch { return false; }
}
/** Copy an own data member without retaining caller-owned objects or accessors. */
export function snapshotEnvelopeMember(input:object,fixed:Record<string,unknown>,key:PropertyKey,detectProxy?:ProxyDetector):boolean {
  const descriptor=Object.getOwnPropertyDescriptor(input,key);
  if (typeof key!=='string' || !descriptor?.enumerable || !Object.hasOwn(descriptor,'value')) return false;
  const value=descriptor.value;
  let detached:unknown=value;
  if (key==='data' || key==='set' || key==='unset') detached=snapshotPayload(value,key,detectProxy);
  else if (value !== null && typeof value==='object') detached=undefined;
  Object.defineProperty(fixed,key,{value:detached,enumerable:true});
  return true;
}
/** Detach the requested envelope before a transaction can await authorization. */
export function snapshotRequest(input: unknown, detectProxy?:ProxyDetector): unknown {
  if (input === null || typeof input !== 'object') return input;
  if (detectProxy?.(input)) throw new EngineError('INVALID_ARGUMENT');
  const fixed:Record<string,unknown>=Object.create(null);
  // Retain malformed shape as data so the requested collection is authorized first.
  // Never retain the caller's prototype or invoke an accessor while taking the snapshot.
  let malformed=Array.isArray(input) || (Object.getPrototypeOf(input)!==Object.prototype && Object.getPrototypeOf(input)!==null);
  const keys=Reflect.ownKeys(input);
  for (let i=0;i<keys.length;i++) {
    const key=Object.getOwnPropertyDescriptor(keys,i)!.value as PropertyKey;
    if (!snapshotEnvelopeMember(input,fixed,key,detectProxy)) malformed=true;
  }
  if (malformed) Object.defineProperty(fixed,Symbol('malformed envelope'),{value:true,enumerable:true});
  return fixed;
}

/** Validate the detached operation envelope before deriving any record facts. */
export function requestOperation(fields:Record<string,unknown>):RecordMutation {
  const operation=fields.operation;
  if (!arrayHas(['create','replace','patch','delete'],operation) || !unicodeString(fields.idempotencyKey) ||
    !fields.idempotencyKey || utf8Bytes(fields.idempotencyKey)>MAX_INDEX_PART_BYTES)
    throw new EngineError('INVALID_ARGUMENT');
  const has=(key:string)=>Object.hasOwn(fields,key);
  let invalidShape:boolean;
  if (operation==='create') invalidShape=has('id') || has('expectedRevision') || has('set') || has('unset') || !has('data');
  else {
    invalidShape=!unicodeString(fields.id) || !fields.id || !isSafeInteger(fields.expectedRevision) ||
      (fields.expectedRevision as number)<1 || has('externalKey');
    if (operation==='replace') invalidShape ||= !has('data') || has('set') || has('unset');
    else if (operation==='patch') invalidShape ||= !has('set') || !has('unset') || has('data');
    else invalidShape ||= has('data') || has('set') || has('unset');
  }
  if (invalidShape || has('expectedSchemaVersion') &&
    (!isSafeInteger(fields.expectedSchemaVersion) || (fields.expectedSchemaVersion as number)<1))
    throw new EngineError('INVALID_ARGUMENT');
  return operation as RecordMutation;
}

/** Canonicalize payload members after authorization and replay admission. */
export function prepareCanonicalFields(fields:Record<string,unknown>,operation:RecordMutation,detectProxy?:ProxyDetector):void {
  if (operation==='create' || operation==='replace') {
    plainJson(fields.data,'SCHEMA_INVALID',0,new Set<object>(),detectProxy);
    fields.data=JSON.parse(canonical(fields.data as Json));
  }
  if (operation==='patch') {
    if (!fields.set || typeof fields.set!=='object' || Array.isArray(fields.set) || !Array.isArray(fields.unset)) throw new EngineError('INVALID_ARGUMENT');
    plainJson(fields.set,'SCHEMA_INVALID',0,new Set<object>(),detectProxy);
    plainJson(fields.unset,'INVALID_ARGUMENT',0,new Set<object>(),detectProxy);
    validateUnsetPaths(fields.unset as unknown[],fields.set as object);
    fields.set=JSON.parse(canonical(fields.set as Json));
    fields.unset=JSON.parse(canonical(fields.unset as Json));
  }
}
/** Reject repeated, nonstring, or set-and-unset patch paths. */
export function validateUnsetPaths(unset:unknown[],set:object):void {
  const seen = new Set<string>();
  for (let i=0;i<unset.length;i++) {
    const path=Object.getOwnPropertyDescriptor(unset,i)!.value;
    if (!unicodeString(path) || !path || Object.hasOwn(set,path)) throw new EngineError('INVALID_ARGUMENT');
    if (setHas(seen,path)) invalid();
    setAdd(seen,path);
  }
}
/** Bind the canonical request digest to collection and credential scope. */
export function requestFingerprintFields(fields:Record<string,unknown>,normalized:string|undefined,scope:Pick<RuleScope,'collectionId'|'credentialId'>):Record<string,Json> {
  const payload: Record<string,Json>=Object.create(null);
  const fingerprintFields=['operation','id','externalKey','data','set','unset','expectedRevision','expectedSchemaVersion'];
  for (let i=0;i<fingerprintFields.length;i++) { // NOSONAR -- own-slot scan avoids replaced array iterators
    const key=fingerprintFields[i];
    if (Object.hasOwn(fields,key)) payload[key]=key==='externalKey' ? normalized! : fields[key] as Json;
  }
  payload.collection=scope.collectionId;
  payload.credential=scope.credentialId;
  return payload;
}

/** Apply only declared optional unsets to the prior canonical record. */
export function applyPatch(previous:Record<string,Json>,fields:Record<string,unknown>,definition:CollectionDefinition):Record<string,Json> {
  const data={...previous,...fields.set as Record<string,Json>};
  const unset=fields.unset as string[];
  for (let i=0;i<unset.length;i++) { // NOSONAR -- own-slot scan avoids replaced array iterators
    const path=unset[i];
    if (!Object.hasOwn(definition.schema,'properties') || !Object.hasOwn(definition.schema.properties!,path) ||
      arrayHas(Object.hasOwn(definition.schema,'required') ? definition.schema.required! : [],path))
      throw new EngineError('INVALID_ARGUMENT','Unset requires a declared optional field');
    delete data[path];
  }
  return data;
}

/** Check declared lifecycle transitions after the record has been validated. */
export function checkLifecycle(data:Record<string,Json>,previous:Record<string,Json>|undefined,
  operation:RecordMutation,definition:CollectionDefinition):void {
  if (!Object.hasOwn(definition,'lifecycle') || !definition.lifecycle) return;
  const {field,transitions}=definition.lifecycle;
  const to=Object.hasOwn(data,field) ? data[field] : undefined;
  const from=previous && Object.hasOwn(previous,field) ? previous[field] : undefined;
  const changed=from!==to;
  const transition=typeof from==='string' && Object.hasOwn(transitions,from) ? transitions[from] : undefined;
  const invalid=operation==='create' ? !arrayHas(definition.lifecycle.initial,to) :
    changed && (!transition || !arrayHas(transition,to));
  if (invalid)
    throw new EngineError('SCHEMA_INVALID','Lifecycle transition is not declared');
}

export function keyIdentity(mode: ScopedKey['mode'], key: string): string {
  if (mode === 'external') return externalKey(key);
  if (mode !== 'generated' || !identifier(key)) invalid();
  return key;
}

/** The holder of a unique tuple decides the code. A taken external key is KEY_RESERVED whether its holder is live or deleted. */
export function checkReservation(owner: Pick<RecordState, 'tombstone'>): never {
  throw new EngineError(owner.tombstone ? 'KEY_RESERVED' : 'UNIQUE_CONFLICT');
}

/** A revision at the largest safe number is refused on purpose, although the Postgres store would still
 * count on: JavaScript could no longer tell it from the next one, so a later precondition would mean nothing. */
export function nextRevision(current: Pick<RecordState, 'revision' | 'tombstone'> | null, expected: number): Revision {
  if (!isSafeInteger(expected) || expected < 1) invalid();
  if (!current || current.tombstone) throw new EngineError('NOT_FOUND');
  if (current.revision !== expected) throw new EngineError('REVISION_CONFLICT', 'Record revision changed', current.revision);
  if (!isSafeInteger(expected + 1)) throw new EngineError('CONFLICT', 'Revision exhausted');
  return parseRevision(expected + 1);
}

export function prepareRecordPayload(fields: Record<string, unknown>, operation: RecordMutation,
  normalized: string | undefined, scope: Pick<RuleScope, 'collectionId' | 'credentialId'>): Promise<string> {
  prepareCanonicalFields(fields, operation);
  if (operation !== 'delete') canonicalJsonObject(canonical((operation === 'patch' ? fields.set : fields.data) as Json));
  return fingerprint(requestFingerprintFields(fields, normalized, scope));
}

export function prepareMutation(fields: Record<string, unknown>, operation: Exclude<RecordMutation, 'delete'>,
  definition: CollectionDefinition, previous?: Record<string, Json>) {
  const data = operation === 'patch' ? applyPatch(previous!, fields, definition) : fields.data as Record<string, Json>;
  validateParsedValue(data, definition.schema);
  const canonicalData = canonical(data);
  if (utf8Bytes(canonicalData) > MAX_JSON_BYTES) throw new EngineError('SCHEMA_INVALID', 'Record exceeds canonical byte limit');
  checkLifecycle(data, previous, operation, definition);
  return { canonicalData, ...derivedParsedValues(data, definition) };
}
