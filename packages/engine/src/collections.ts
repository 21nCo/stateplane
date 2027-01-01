import type { Capability, CollectionKind } from '@stateplane/contracts';
import { EngineError } from './errors.js';
import { append, isSafeInteger, utf8Bytes } from './intrinsics.js';
import { canonical, includes as has, MAX_INDEX_PART_BYTES, plainJson, scalarString, type ProxyDetector } from './schema.js';
import type { CollectionDefinition, Json } from './types.js';

export interface RuleScope {
  spaceId: string; collectionId: string; principalId: string; credentialId: string;
  capability: Capability | 'outbox:worker'; policyVersion: number; placementGeneration: number;
}
export const validVersion = (n: unknown): n is number => isSafeInteger(n) && (n as number) > 0;
export function capabilityKind(capability: Capability): CollectionKind {
  return capability.startsWith('files:') ? 'drive' : 'records';
}
/** Definition discovery is available to keys that can read, write or define
 * records; other direct registry scopes retain their own grant plus schema. */
export function discoveryGrants(capability:RuleScope['capability']):readonly Capability[] {
  if (capability==='outbox:worker' || capabilityKind(capability)!=='records') return [];
  if (capability==='records:read') return ['records:read','records:write','schema:write'];
  return [capability,'schema:write'];
}
/** Merge declared paths without trusting a replaced Set or array method. */
export const declaredFields=(first:readonly string[],second:readonly string[]):string[]=>{
  const fields:string[]=[];
  for (let i=0;i<first.length;i++) if (!has(fields,first[i])) append(fields,first[i]); // NOSONAR -- own-slot scan avoids replaced array iterators
  for (let i=0;i<second.length;i++) if (!has(fields,second[i])) append(fields,second[i]); // NOSONAR -- own-slot scan avoids replaced array iterators
  return fields;
};
interface DiscoveryRow {
  kind?: CollectionKind;
  grant_current: boolean; capabilities?: Capability[]; canonical_definition: string;
  ready_fields?: string[]; pending_fields?: string[];
}
export const visibleDiscoveryRow=(item:DiscoveryRow,space:{owner_principal_id:string},scope:RuleScope):boolean=>{
  if (space.owner_principal_id===scope.principalId) return true;
  if (!item.grant_current) return false;
  const grants=discoveryGrants(scope.capability);
  for (let i=0;i<grants.length;i++) { // NOSONAR -- do not trust a replaced array iterator at this grant boundary
    if (has(item.capabilities??[],Object.getOwnPropertyDescriptor(grants,i)!.value)) return true;
  }
  return false;
};
/** Assemble only authorized definitions after the scoped read completes. */
export function discoveredDefinitions(rows:DiscoveryRow[],space:{owner_principal_id:string},scope:RuleScope):
  Array<{definition:CollectionDefinition;ready:string[];pending:string[]}> {
  const collections:Array<{definition:CollectionDefinition;ready:string[];pending:string[]}>=[];
  for (let i=0;i<rows.length;i++) { // NOSONAR -- own-slot scan avoids replaced array iterators
    const item=rows[i];
    if (item.kind==='drive') {
      if (space.owner_principal_id===scope.principalId || (item.grant_current && item.capabilities?.length))
        throw new EngineError('INVALID_ARGUMENT');
      continue;
    }
    if (!visibleDiscoveryRow(item,space,scope)) continue;
    append(collections,{definition:JSON.parse(item.canonical_definition),
      ready:item.ready_fields??[],pending:item.pending_fields??[]});
  }
  return collections;
}
/** Snapshot a schema scope; discovery accepts a space scope without a collection ID. */
export const snapshotScope=<S extends RuleScope>(scope:S,collectionRequired=true):S=>{
  const fixed=Object.freeze({...scope});
  if (!scalarString(fixed.spaceId) || !fixed.spaceId || utf8Bytes(fixed.spaceId)>512 ||
    !scalarString(fixed.principalId) || !fixed.principalId || utf8Bytes(fixed.principalId)>512 ||
    !scalarString(fixed.credentialId) || !fixed.credentialId || utf8Bytes(fixed.credentialId)>512)
    throw new EngineError('INVALID_ARGUMENT');
  if (((collectionRequired || fixed.collectionId !== undefined) &&
      (!scalarString(fixed.collectionId) || !fixed.collectionId || utf8Bytes(fixed.collectionId)>MAX_INDEX_PART_BYTES)) ||
    !validVersion(fixed.policyVersion) || !validVersion(fixed.placementGeneration)) throw new EngineError('INVALID_ARGUMENT');
  return fixed;
};
/** Detach a definition before asynchronous authorization and validation. */
export const snapshotDefinition=(input:unknown, detectProxy?:ProxyDetector):(()=>unknown)=>{
  try {
    plainJson(input,'SCHEMA_UNSUPPORTED',0,undefined,detectProxy);
    const fixed=JSON.parse(canonical(input as Json));
    return ()=>fixed;
  } catch (error) {
    // Keep malformed input detached, but retain the authorization boundary.
    return ()=>{ throw error; };
  }
};
