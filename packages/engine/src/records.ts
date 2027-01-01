import type { Revision } from '@stateplane/contracts';
import { EngineError, invalid } from './errors.js';
import { createObject, hasOwn, isArray, parseJson, utf8Bytes } from './intrinsics.js';
import type { EngineTx } from './port.js';
import { nextRevision, prepareMutation, prepareRecordPayload, requestOperation } from './record-rules.js';
import { externalKey, includes, MAX_JSON_BYTES } from './schema.js';
import type { CollectionRef, Json, ReceiptHandle, RecordChange, RecordMutation, UniqueValue } from './types.js';

const accepted = ['operation', 'idempotencyKey', 'id', 'externalKey', 'data', 'set', 'unset', 'expectedRevision',
  'expectedSchemaVersion'];

/** Only parser-owned objects enter the engine. Keep payload checks behind the receipt fence. */
function envelope(text: string, route?: RecordMutation): Record<string, unknown> {
  if (typeof text !== 'string' || utf8Bytes(text) > MAX_JSON_BYTES) invalid();
  let input: unknown;
  try { input = parseJson(text); } catch { invalid(); }
  if (!input || typeof input !== 'object' || isArray(input)) invalid();
  const fields: Record<string, unknown> = createObject(null);
  const keys = Object.keys(input);
  for (let i = 0; i < keys.length; i++) {
    const name = keys[i];
    if (!includes(accepted, name)) invalid();
    fields[name] = (input as Record<string, unknown>)[name];
  }
  if (route) {
    if (hasOwn(fields, 'operation') && fields.operation !== route) invalid();
    fields.operation = route;
  }
  return fields;
}

async function authorize(tx: EngineTx, target: CollectionRef) {
  if (target.spaceId !== tx.scope.spaceId || tx.scope.mode === 'read') throw new EngineError('FORBIDDEN');
  const facts = (await tx.policy([{ ...target, capability: 'records:write' }]))[0];
  if (!facts || facts.collectionId !== target.collectionId || facts.spaceId !== target.spaceId ||
    facts.capability !== 'records:write' || facts.policyVersion !== tx.scope.policyVersion ||
    facts.placementGeneration !== tx.scope.placementGeneration) throw new EngineError('FORBIDDEN');
  if (facts.kind !== 'records') invalid();
  if (facts.collectionLifecycle !== 'active') throw new EngineError('SPACE_UNAVAILABLE');
  return facts;
}

async function stage(tx: EngineTx, target: CollectionRef, fields: Record<string, unknown>, operation: RecordMutation) {
  const { definition } = await tx.collection(target);
  if (hasOwn(fields, 'expectedSchemaVersion') && fields.expectedSchemaVersion !== definition.version)
    throw new EngineError('SCHEMA_CONFLICT');
  const base = { ...target, expectedSchemaVersion: definition.version };
  const recordId = fields.id as string, expectedRevision = fields.expectedRevision as Revision;
  let previous: Record<string, Json> | undefined;
  if (operation !== 'create') {
    const current = await tx.preimage({ ...target, id: recordId });
    nextRevision(current, expectedRevision);
    if (operation !== 'delete') previous = parseJson(current!.canonicalData) as Record<string, Json>;
  }

  let change: RecordChange, unique: readonly UniqueValue[] = [];
  if (operation === 'delete') {
    await tx.applyLinks({ operation: 'deleteEndpoint', endpoint: { ...target, kind: 'record', id: recordId } });
    change = { ...base, operation, recordId, expectedRevision };
  } else {
    const image = prepareMutation(fields, operation, definition, previous);
    const data = { ...base, canonicalData: image.canonicalData, indexes: image.indexes };
    unique = image.unique;
    change = operation === 'create'
      ? { ...data, operation, ...(hasOwn(fields, 'externalKey') ? { normalizedExternalKey: fields.externalKey as string } : {}) }
      : { ...data, operation, recordId, expectedRevision };
  }
  const { ref, revision } = await tx.compareAndSet(change);
  await tx.reserveKeys(operation === 'delete' ? { ref, revision, mode: 'retain' } : { ref, revision, mode: 'replace', unique });
  return { ref, revision };
}

async function execute(tx: EngineTx, target: CollectionRef, text: string, route?: RecordMutation,
  replayOnly = false): Promise<ReceiptHandle> {
  const facts = await authorize(tx, target);
  const fields = envelope(text, route);
  const operation = requestOperation(fields);
  const key = { operation, idempotencyKey: fields.idempotencyKey as string };
  const normalized = hasOwn(fields, 'externalKey') ? externalKey(fields.externalKey) : undefined;
  if (normalized !== undefined) fields.externalKey = normalized;

  const saved = await tx.receipt(key, target);
  if (saved.state === 'replay' && saved.collectionId !== target.collectionId)
    await authorize(tx, { ...target, collectionId: saved.collectionId });
  if (saved.state === 'new' && (replayOnly || tx.scope.mode !== 'write' || facts.spaceLifecycle !== 'active'))
    throw new EngineError('SPACE_UNAVAILABLE');

  const requestDigest = await prepareRecordPayload(fields, operation, normalized,
    { collectionId: target.collectionId, credentialId: tx.scope.credential.credentialId });
  if (saved.state === 'replay') {
    if (saved.collectionId !== target.collectionId || saved.requestDigest !== requestDigest)
      throw new EngineError('IDEMPOTENCY_MISMATCH');
    return saved.receipt;
  }
  const staged = await stage(tx, target, fields, operation);
  return tx.appendFacts({ key, requestDigest, ...staged });
}

/** One whole mutation at a time, so an overlapping retry finds the finished receipt and a caught failure still rolls back. */
function enter(tx: EngineTx, { spaceId, collectionId }: CollectionRef, text: string, route?: RecordMutation, replayOnly = false) {
  return tx.mutation(inner => execute(inner, { spaceId, collectionId }, text, route, replayOnly));
}

/** Pass a v1 JSON envelope. Only call committed() after the surrounding transaction resolves. */
export const mutateRecord = (tx: EngineTx, collection: CollectionRef, text: string) => enter(tx, collection, text);
export const replayRecord = (tx: EngineTx, collection: CollectionRef, text: string) => enter(tx, collection, text, undefined, true);
/** A routed request may omit operation. A conflicting operation is never silently overridden. */
export const createRecord = (tx: EngineTx, collection: CollectionRef, text: string) => enter(tx, collection, text, 'create');
export const replaceRecord = (tx: EngineTx, collection: CollectionRef, text: string) => enter(tx, collection, text, 'replace');
export const patchRecord = (tx: EngineTx, collection: CollectionRef, text: string) => enter(tx, collection, text, 'patch');
export const tombstoneRecord = (tx: EngineTx, collection: CollectionRef, text: string) => enter(tx, collection, text, 'delete');
