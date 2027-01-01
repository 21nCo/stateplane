import test from 'node:test';
import assert from 'node:assert/strict';
import { types } from 'node:util';
import { sha256Hex } from '../packages/contracts/dist/index.js';
import {
  bindSchema, canonical, canonicalJsonObject, checkContent, checkLifecycle, claimContent, claimTransition, compatible,
  derivedValues, endpointVisible, externalKey, fingerprint, incidentDetaches, nextRevision, requestFingerprintFields,
  prepareCanonicalFields, sameReview, snapshotPredicates, snapshotRequest, utcInstant, validateDefinition, validateLink, validateValue
} from '../packages/engine/dist/index.js';

const definition = {
  slug: 'entries', version: 1, unique: [{ name: 'tuple', paths: ['tag', 'n'] }],
  filterable: ['tag', 'n'], sortable: ['n', 'time'],
  schema: { $schema: 'https://json-schema.org/draft/2020-12/schema', type: 'object', additionalProperties: false,
    properties: { tag: { type: ['null', 'string'] }, n: { type: 'integer' }, time: { type: 'string', format: 'date-time' },
      state: { type: 'string', enum: ['new', 'done'] } }, required: ['state'] },
  lifecycle: { field: 'state', initial: ['new'], transitions: { new: ['done'], done: [] } }
};

test('definition snapshots enforce compatibility, schema constraints, bounds and lifecycle', () => {
  const def = validateDefinition(definition);
  assert.notEqual(def.schema, definition.schema);
  assert.throws(() => validateDefinition({ ...def, other: true }), { code: 'SCHEMA_UNSUPPORTED' });
  assert.throws(() => validateDefinition({ ...def, unique: [...def.unique, ...def.unique] }), { code: 'SCHEMA_UNSUPPORTED' });
  assert.throws(() => compatible(def, { ...def, version: 2, unique: [] }), { code: 'SCHEMA_BREAKING' });
  assert.throws(() => validateValue({ state: 'new', n: 1.5 }, def.schema), { code: 'SCHEMA_INVALID' });
  assert.throws(() => checkLifecycle({ state: 'done' }, undefined, 'create', def), { code: 'SCHEMA_INVALID' });
  checkLifecycle({ state: 'done' }, { state: 'new' }, 'patch', def);
  assert.throws(() => checkLifecycle({ state: 'new' }, { state: 'done' }, 'replace', def), { code: 'SCHEMA_INVALID' });
  assert.throws(() => nextRevision({ tombstone: true, revision: 1 }, 1), { code: 'NOT_FOUND' });
  assert.throws(() => nextRevision({ revision: Number.MAX_SAFE_INTEGER }, Number.MAX_SAFE_INTEGER), { code: 'CONFLICT' });
});

test('external keys, tuples, index spelling and exact UTC instants use separate comparison rules', () => {
  assert.equal(externalKey('\u0085e\u0301\u3000'), 'é');
  assert.equal(externalKey('\ufeff'), '\ufeff');
  for (const value of ['\u0085', '\udfff', 'é'.repeat(129)]) assert.throws(() => externalKey(value), { code: 'INVALID_ARGUMENT' });
  const data = { state: 'new', tag: 'e\u0301', n: 2, time: '2016-12-31T23:59:60.001000Z' };
  const { unique, indexes } = derivedValues(data, definition);
  assert.deepEqual(unique, [{ name: 'tuple', encodedValue: 'string:2:éinteger:1:2' }]);
  assert.deepEqual(indexes.map(i => i.value), [data.tag, 2, '2016-12-31T23:59:60.001Z']);
  assert.deepEqual(derivedValues({ ...data, tag: null }, definition).unique, []);
  assert.throws(() => utcInstant('2020-12-31T23:59:60Z'), { code: 'SCHEMA_INVALID' });
  assert.throws(() => snapshotPredicates([{ field: 'n', operator: 'in', kind: 'number', value: [1, null] }]),
    { code: 'INVALID_ARGUMENT' });
});

test('canonical JSON and request SHA-256 bind the normalized key, collection and credential', async () => {
  const input = { operation: 'create', externalKey: ' é ', data: { '2': 2, '10': 10, '𐀀': 1, '\ue000': null } };
  const json = '{"10":10,"2":2,"\ue000":null,"𐀀":1}';
  assert.equal(canonical(input.data), json);
  assert.equal(canonicalJsonObject(json), json);
  assert.throws(() => canonicalJsonObject('{"b":1,"a":2}'), { code: 'SCHEMA_INVALID' });
  const fields = requestFingerprintFields(input, 'é', { collectionId: 'entries', credentialId: 'actor' });
  assert.equal(await fingerprint(fields), await sha256Hex('{"collection":"entries","credential":"actor","data":' +
    json + ',"externalKey":"é","operation":"create"}'));
});

test('a host can reject object proxies before traps and use parsed JSON without a detector', () => {
  let traps = 0;
  const proxy = new Proxy({}, { ownKeys() { traps++; throw Error(); }, getPrototypeOf() { traps++; throw Error(); } });
  for (const detector of [types.isProxy, undefined]) {
    const schema = bindSchema(detector, error => error);
    assert.throws(() => schema.validateDefinition({ ...definition, schema: proxy }), { code: 'SCHEMA_UNSUPPORTED' });
    assert.deepEqual(schema.validateParsedDefinition(definition), definition);
  }
  assert.equal(traps, 0);
});

test('a proxied patch member fails as it does in Postgres, without a trap', () => {
  const trap = () => assert.fail('a trap ran');
  const revoked = Proxy.revocable({}, {});
  revoked.revoke();
  const code = members => {
    const fields = snapshotRequest({ operation: 'patch', set: { label: 'x' }, unset: [], ...members }, types.isProxy);
    try { prepareCanonicalFields(fields, 'patch', types.isProxy); } catch (error) { return error.code; }
  };
  const live = target => new Proxy(target, { get: trap, ownKeys: trap, getPrototypeOf: trap, getOwnPropertyDescriptor: trap });
  assert.equal(code({}), undefined);
  assert.equal(code({ set: live({ label: 'x' }) }), 'SCHEMA_INVALID');
  for (const members of [{ set: live([]) }, { set: revoked.proxy }, { unset: live([]) }]) assert.equal(code(members), 'INVALID_ARGUMENT');
});

test('claim ranges and times are bounded, review changes only the claim revision', () => {
  const input = { statement: 'observed', attributedTo: 'writer',
    evidence: [{ collectionId: 'entries', sourceId: 'source', extractionVersion: 1, start: 0, end: 2 }] };
  const content = claimContent(input);
  checkContent(content, 0, [{ live: true, length: 2 }]);
  assert.throws(() => checkContent(content, 0, [{ live: true, length: 1 }]), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => claimContent({ ...input, observedAt: '2026-01-01T00:00:00.0001Z' }), { code: 'INVALID_ARGUMENT' });
  assert.deepEqual(claimTransition('review', 1, 1, false, false, 'accepted'), { revision: 2, replayed: false, status: 'accepted' });
  assert.equal(claimTransition('revise', 2, 2, false).status, 'unreviewed');
  assert.throws(() => claimTransition('revise', 1, 3, false), { code: 'REVISION_CONFLICT' });
});

test('endpoint ownership, visibility and restrict policy apply to both directions', () => {
  const owner = { spaceId: 'space', collectionId: 'entries' };
  const from = { ...owner, kind: 'record', id: 'first' }, to = { ...owner, kind: 'claim', id: 'second' };
  const link = { ...owner, from, to, type: 'supports', policy: 'detach' };
  validateLink(owner, link);
  assert.throws(() => validateLink(owner, { ...link, to: from }), { code: 'INVALID_ARGUMENT' });
  assert.equal(endpointVisible(to, ['hidden'], collection => collection !== 'hidden'), false);
  assert.deepEqual(incidentDetaches(to, [link]), [link]);
  assert.throws(() => incidentDetaches(from, [link, { ...link, from: to, to: from, policy: 'restrict' }]),
    { code: 'LINK_RESTRICTED' });
});

test('review replay binds the successor, immutable claim content, reviewer and credential', () => {
  const base = { ...claimContent({ statement: 'item', attributedTo: 'origin' }), collectionId: 'entries', claimId: 'claim', revision: 1 };
  const next = { ...base, previousRevision: 1, revision: 2, recordedBy: 'reviewer', review: { status: 'accepted' } };
  const actor = { principalId: 'reviewer', credentialId: 'test-credential' };
  const matches = (row, id = actor.credentialId) => sameReview(base, row, id, actor, 'accepted');
  assert.equal(matches(next), true);
  assert.equal(matches(next, 'other'), false);
  assert.equal(matches({ ...next, statement: 'different' }), false);
});
