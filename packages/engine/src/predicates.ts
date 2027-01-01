import { sha256Hex } from '@stateplane/contracts';
import type { ScalarPredicate, RecordSort } from './types.js';
import { EngineError } from './errors.js';
import { append, ArrayPrototype, freeze, hasOwn, isArray, isFiniteNumber, ObjectPrototype, ownDescriptor, ownKeys,
  parseJson, prototypeOf, utf8Bytes } from './intrinsics.js';
import { includes as arrayHas, MAX_INDEX_PART_BYTES, MAX_INDEX_VALUE_BYTES, utcInstant, type ProxyDetector } from './schema.js';
import { identifier as scalarString, MAX_IN_VALUES, MAX_PREDICATES, MAX_PREDICATE_BYTES, valueString } from './validation.js';

const COMPARISON_OPERATORS: readonly string[] = Object.freeze(['eq','lt','lte','gt','gte','in']);
export function validPredicateValue(kind:string,value:unknown):boolean {
  if (kind==='number') return typeof value==='number' && isFiniteNumber(value);
  if (kind==='boolean') return typeof value==='boolean';
  if (kind==='string') return valueString(value) && utf8Bytes(value)<=MAX_INDEX_VALUE_BYTES;
  if (kind==='date-time') {
    if (!scalarString(value) || utf8Bytes(value)>MAX_INDEX_VALUE_BYTES) return false;
    try { utcInstant(value); return true; } catch { return false; }
  }
  return false;
}

export function snapshotPredicates(source: readonly ScalarPredicate[], detectProxy?: ProxyDetector): readonly ScalarPredicate[] {
  if ((detectProxy?.(source)) || !isArray(source) ||
    prototypeOf(source)!==ArrayPrototype || source.length > MAX_PREDICATES || ownKeys(source).length!==source.length+1)
    throw new EngineError('INVALID_ARGUMENT');
  const result: ScalarPredicate[]=[];
  for (let i=0;i<source.length;i++) {
    const item=ownDescriptor(source,i)?.value;
    append(result,snapshotPredicate(item,detectProxy));
  }
  return freeze(result);
}
export function parseSerializedPredicates(serialized:string):readonly ScalarPredicate[] {
  if (typeof serialized!=='string' || utf8Bytes(serialized)>MAX_PREDICATE_BYTES) throw new EngineError('INVALID_ARGUMENT');
  try { return snapshotPredicates(parseJson(serialized) as readonly ScalarPredicate[]); }
  catch { throw new EngineError('INVALID_ARGUMENT'); }
}
/** Retain a predicate's own data properties and reject decorated objects. */
export function predicateDataKeys(item:object,kind:unknown):void {
  const accepted=kind==='null' ? ['field','kind','operator'] : ['field','kind','operator','value'];
  const keys=ownKeys(item);
  if (keys.length!==accepted.length) throw new EngineError('INVALID_ARGUMENT');
  for (let j=0;j<keys.length;j++) { // NOSONAR -- own-slot scan avoids replaced array iterators
    const key=keys[j],descriptor=ownDescriptor(item,key);
    if (typeof key!=='string' || !arrayHas(accepted,key) || !descriptor?.enumerable || !hasOwn(descriptor,'value'))
      throw new EngineError('INVALID_ARGUMENT');
  }
}
export function snapshotInValues(value:unknown,kind:string,detectProxy?: ProxyDetector):readonly (string|number|boolean)[] {
  // A proxy is refused before any other inspection, so neither a trap nor a revoked proxy's TypeError is reached.
  if (!value || typeof value!=='object' || (detectProxy?.(value)) || !isArray(value) ||
    prototypeOf(value)!==ArrayPrototype || value.length<1 || value.length>MAX_IN_VALUES ||
    ownKeys(value).length!==value.length+1) throw new EngineError('INVALID_ARGUMENT');
  const values:(string|number|boolean)[]=[];
  for (let i=0;i<value.length;i++) {
    const descriptor=ownDescriptor(value,i);
    if (!descriptor?.enumerable || !hasOwn(descriptor,'value') || !validPredicateValue(kind,descriptor.value))
      throw new EngineError('INVALID_ARGUMENT');
    append(values,descriptor.value);
  }
  return freeze(values);
}
export function snapshotPredicate(item:unknown,detectProxy?: ProxyDetector):ScalarPredicate {
  if (!item || typeof item!=='object' || (detectProxy?.(item)) ||
    (prototypeOf(item)!==ObjectPrototype && prototypeOf(item)!==null)) throw new EngineError('INVALID_ARGUMENT');
  const field=ownDescriptor(item,'field')?.value;
  const kind=ownDescriptor(item,'kind')?.value;
  const operator=ownDescriptor(item,'operator')?.value;
  const value=ownDescriptor(item,'value')?.value;
  predicateDataKeys(item,kind);
  // A primitive allowlisted operator before any coercion, lookup or comparison.
  if (!scalarString(field) || typeof operator!=='string' ||
    (kind==='null' ? operator!=='isNull' : !arrayHas(COMPARISON_OPERATORS,operator))) throw new EngineError('INVALID_ARGUMENT');
  if (kind==='null') return freeze({field,kind,operator}) as ScalarPredicate;
  if (operator==='in') {
    return freeze({field,kind,operator,value:snapshotInValues(value,kind,detectProxy)}) as ScalarPredicate;
  }
  if (!validPredicateValue(kind,value)) throw new EngineError('INVALID_ARGUMENT');
  return freeze({field,kind,operator,value}) as ScalarPredicate;
}

export function snapshotSort(input: RecordSort | undefined,detectProxy?: ProxyDetector): RecordSort | undefined {
  if (input===undefined) return undefined;
  if (!input || typeof input!=='object' || (detectProxy?.(input)) ||
    (Object.getPrototypeOf(input)!==Object.prototype && Object.getPrototypeOf(input)!==null) ||
    Reflect.ownKeys(input).length!==2 || !Object.hasOwn(input,'field') || !Object.hasOwn(input,'direction'))
    throw new EngineError('INVALID_ARGUMENT');
  const fieldDescriptor=Object.getOwnPropertyDescriptor(input,'field');
  const directionDescriptor=Object.getOwnPropertyDescriptor(input,'direction');
  if (!fieldDescriptor?.enumerable || !Object.hasOwn(fieldDescriptor,'value') ||
    !directionDescriptor?.enumerable || !Object.hasOwn(directionDescriptor,'value')) throw new EngineError('INVALID_ARGUMENT');
  const field=fieldDescriptor.value;
  const direction=directionDescriptor.value;
  if (!scalarString(field) || !field || utf8Bytes(field)>MAX_INDEX_PART_BYTES ||
    !arrayHas(['asc','desc'],direction)) throw new EngineError('INVALID_ARGUMENT');
  return Object.freeze({field,direction});
}

export function digestQuery(predicates: readonly ScalarPredicate[], sort: RecordSort | undefined, limit: number): Promise<string> {
  return sha256Hex(JSON.stringify({ predicates, sort: sort ?? null, limit }));
}

export function findDeclaration<T extends { field_name?: unknown }>(rows: readonly T[], field: string): T | undefined {
  for (let i = 0; i < rows.length; i++) {
    const entry = ownDescriptor(rows, i)?.value as T | undefined;
    if (entry?.field_name === field) return entry;
  }
  return undefined;
}
