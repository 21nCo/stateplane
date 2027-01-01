import { strict as assert } from 'node:assert';
import { compareUtf8, type CollectionDefinition, type RecordQuery, type RecordSort, type ScalarPredicate } from '@stateplane/engine';
import type { ConformanceScenario, EngineFixture } from '../conformance.js';
import { read, write } from './support.js';

/** One typed field of every kind, a single-field and a two-field unique tuple. */
export const typedDefinition: CollectionDefinition = {
  slug: 'entries', version: 1, filterable: ['tag', 'score', 'done', 'at'], sortable: ['tag', 'score', 'done', 'at'],
  unique: [{ name: 'code', paths: ['code'] }, { name: 'pair', paths: ['label', 'score'] }],
  schema: { $schema: 'https://json-schema.org/draft/2020-12/schema', type: 'object', additionalProperties: false,
    properties: { label: { type: 'string' }, code: { type: 'string' }, tag: { type: ['string', 'null'] }, score: { type: 'number' },
      done: { type: 'boolean' }, at: { type: 'string', format: 'date-time' } }, required: ['label'] }
};

type Data = Record<string, unknown>;
const put = (f: EngineFixture, idempotencyKey: string, data: Data, externalKey?: string) =>
  write(f, { operation: 'create', idempotencyKey, data, ...(externalKey === undefined ? {} : { externalKey }) });
const edit = (f: EngineFixture, id: string, expectedRevision: number, idempotencyKey: string, set: Data) =>
  write(f, { operation: 'patch', id, expectedRevision, idempotencyKey, set, unset: [] });
const remove = (f: EngineFixture, id: string, expectedRevision: number) =>
  write(f, { operation: 'delete', id, expectedRevision, idempotencyKey: 'remove-' + id });
const query = (f: EngineFixture, rest: Partial<RecordQuery>) =>
  read(f, tx => tx.query({ ...f.collection, predicates: [], limit: 100, ...rest }));
const labelOf = (row: { canonicalData: string }): string => JSON.parse(row.canonicalData).label;
const poll = (f: EngineFixture, cursor?: string, limit = 10) =>
  read(f, tx => tx.events({ ...f.collection, limit, ...(cursor === undefined ? {} : { cursor }) }));

const scenarios: Array<Omit<ConformanceScenario, 'definition'>> = [
  {
    name: 'a replaced unique tuple is free again, a live holder conflicts and a deleted one keeps its tuple',
    async run(f) {
      const { ref: { id } } = await put(f, 'first', { label: 'first', code: 'e\u0301' });
      await assert.rejects(put(f, 'retry', { label: 'retry', code: 'é' }), { code: 'UNIQUE_CONFLICT' });
      await edit(f, id, 1, 'move', { code: 'next' });
      const second = await put(f, 'retry', { label: 'retry', code: 'é' });
      await assert.rejects(edit(f, id, 2, 'collision', { code: 'é' }), { code: 'UNIQUE_CONFLICT' });
      const row = await read(f, tx => tx.record({ ...f.collection, id }));
      assert.equal(row?.revision, 2);
      assert.equal(JSON.parse(row!.canonicalData).code, 'next');
      await remove(f, id, 2);
      await assert.rejects(put(f, 'keep', { label: 'keep', code: 'next' }), { code: 'KEY_RESERVED' });
      assert.equal((await read(f, tx => tx.record({ ...f.collection, id: second.ref.id })))?.revision, 1);
    }
  },
  {
    name: 'a unique tuple needs every field, and a taken external key is reported before a taken tuple',
    async run(f) {
      await put(f, 'pair', { label: 'same', score: 1 }, 'item');
      await put(f, 'other', { label: 'same', score: 2 });
      await assert.rejects(put(f, 'pair-again', { label: 'same', score: 1 }), { code: 'UNIQUE_CONFLICT' });
      await put(f, 'partial', { label: 'same' });
      await put(f, 'partial-again', { label: 'same' });
      await assert.rejects(put(f, 'both', { label: 'same', score: 1 }, 'item'), { code: 'KEY_RESERVED' });
    }
  },
  {
    name: 'page, count and exists apply the same typed filters to the current values',
    async run(f) {
      const first = await put(f, 'a', { label: 'a', tag: 'one', score: 2, done: true, at: '2026-01-01T00:00:00.5Z' });
      const second = await put(f, 'b', { label: 'b', tag: 'two', score: 10, done: false, at: '2026-01-01T00:00:00.50Z' });
      await put(f, 'c', { label: 'c', tag: null });
      await put(f, 'd', { label: 'd' });
      const expectRows = async (expected: string[], ...predicates: ScalarPredicate[]) => {
        const filter = { ...f.collection, predicates };
        assert.deepEqual((await query(f, { predicates })).records.map(labelOf).sort(), expected);
        assert.equal(await read(f, tx => tx.count(filter)), expected.length);
        assert.equal(await read(f, tx => tx.exists(filter)), expected.length > 0);
      };
      const one: ScalarPredicate = { field: 'tag', kind: 'string', operator: 'eq', value: 'one' };
      await expectRows(['a', 'b', 'c', 'd']);
      await expectRows(['a'], one);
      await expectRows(['a', 'b'], { field: 'tag', kind: 'string', operator: 'in', value: ['one', 'two'] });
      await expectRows(['c'], { field: 'tag', kind: 'null', operator: 'isNull' });
      await expectRows(['a'], { field: 'tag', kind: 'string', operator: 'lt', value: 'two' });
      await expectRows([], { ...one, value: 'none' });
      await expectRows(['b'], { field: 'score', kind: 'number', operator: 'gt', value: 2 });
      await expectRows(['a', 'b'], { field: 'score', kind: 'number', operator: 'lte', value: 10 });
      await expectRows(['a'], { field: 'done', kind: 'boolean', operator: 'eq', value: true });
      await expectRows(['a', 'b'], { field: 'at', kind: 'date-time', operator: 'eq', value: '2026-01-01T00:00:00.500Z' });
      await expectRows(['a', 'b'], { field: 'at', kind: 'date-time', operator: 'gt', value: '2026-01-01T00:00:00.45Z' });
      await expectRows(['b'], { field: 'tag', kind: 'string', operator: 'gte', value: 'one' },
        { field: 'score', kind: 'number', operator: 'gte', value: 5 });
      await edit(f, first.ref.id, 1, 'move', { tag: 'two' });
      await remove(f, second.ref.id, 1);
      await expectRows([], one);
      await expectRows(['a'], { ...one, value: 'two' });
    }
  },
  {
    name: 'an undeclared field or another kind is a schema conflict, a malformed value an invalid argument',
    async run(f) {
      const attempts: Array<[ScalarPredicate, string]> = [
        [{ field: 'label', kind: 'string', operator: 'eq', value: 'a' }, 'SCHEMA_CONFLICT'],
        [{ field: 'tag', kind: 'number', operator: 'eq', value: 1 }, 'SCHEMA_CONFLICT'],
        [{ field: 'at', kind: 'string', operator: 'eq', value: '2026-01-01T00:00:00Z' }, 'SCHEMA_CONFLICT'],
        [{ field: 'tag', kind: 'string', operator: 'eq', value: 1 }, 'INVALID_ARGUMENT'],
        [{ field: 'at', kind: 'date-time', operator: 'eq', value: 'yesterday' }, 'INVALID_ARGUMENT']
      ];
      for (const [predicate, code] of attempts) {
        const filter = { ...f.collection, predicates: [predicate] };
        await assert.rejects(query(f, filter), { code });
        await assert.rejects(read(f, tx => tx.count(filter)), { code });
        await assert.rejects(read(f, tx => tx.exists(filter)), { code });
      }
      await assert.rejects(query(f, { sort: { field: 'label', direction: 'asc' } }), { code: 'SCHEMA_CONFLICT' });
      await assert.rejects(query(f, { predicates: [attempts[0][0]], limit: 0 }), { code: 'INVALID_ARGUMENT' });
    }
  },
  {
    name: 'sorted pages order missing, null and typed values, break ties by ID and end without a cursor',
    async run(f) {
      const rows: Data[] = [
        { label: 'missing' }, { label: 'null', tag: null },
        // UTF-8 orders these two the other way round than UTF-16 code units do.
        { label: 'astral', tag: '𐀀', score: 10, done: true, at: '2026-01-01T00:00:00.5Z' },
        { label: 'private', tag: '\ue000', score: 2, done: false, at: '2026-01-01T00:00:00.45Z' },
        { label: 'tie-1', tag: 'a', score: -1 }, { label: 'tie-2', tag: 'a', score: 0.5 }
      ];
      const ids = new Map<string, string>();
      for (const data of rows) ids.set(data.label as string, (await put(f, data.label as string, data)).ref.id);
      const byId = (...labels: string[]) => labels.sort((a, b) => compareUtf8(ids.get(a)!, ids.get(b)!));
      const ties = byId('tie-1', 'tie-2'), absent = byId('missing', 'null', 'tie-1', 'tie-2');
      const unscored = byId('missing', 'null');
      const orders: Array<[RecordSort | undefined, string[]]> = [
        [undefined, rows.map(row => row.label as string)],
        [{ field: 'tag', direction: 'asc' }, ['missing', 'null', ...ties, 'private', 'astral']],
        [{ field: 'tag', direction: 'desc' }, ['astral', 'private', ...ties, 'null', 'missing']],
        [{ field: 'score', direction: 'asc' }, [...unscored, 'tie-1', 'tie-2', 'private', 'astral']],
        [{ field: 'score', direction: 'desc' }, ['astral', 'private', 'tie-2', 'tie-1', ...unscored]],
        [{ field: 'done', direction: 'asc' }, [...absent, 'private', 'astral']],
        [{ field: 'at', direction: 'desc' }, ['astral', 'private', ...absent]]
      ];
      for (const [sort, expected] of orders) for (const limit of [1, 4, rows.length]) {
        const seen: string[] = [];
        let cursor: string | undefined;
        for (let pages = Math.ceil(rows.length / limit); pages > 0; pages--) {
          const page = await query(f, { limit, ...(sort && { sort }), ...(cursor && { cursor }) });
          assert.equal(page.records.length, Math.min(limit, rows.length - seen.length));
          seen.push(...page.records.map(labelOf));
          assert.equal(page.nextCursor === null, pages === 1);
          cursor = page.nextCursor ?? undefined;
        }
        assert.deepEqual(seen, expected);
      }
    }
  },
  {
    name: 'a page ends before 2 MiB of canonical data and its cursor continues with the rest',
    async run(f) {
      const label = 'x'.repeat(900_000);
      for (const name of ['a', 'b', 'c']) await put(f, name, { label: name + label });
      const page = await query(f, {});
      assert.deepEqual(page.records.map(row => labelOf(row)[0]), ['a', 'b']);
      const rest = await query(f, { cursor: page.nextCursor! });
      assert.deepEqual(rest.records.map(row => labelOf(row)[0]), ['c']);
      assert.equal(rest.nextCursor, null);
    }
  },
  {
    name: 'a page cursor continues the same query in any property order and no other query',
    async run(f) {
      for (const label of ['a', 'b', 'c']) await put(f, label, { label, tag: label });
      const same: Partial<RecordQuery> = { limit: 1, sort: { field: 'tag', direction: 'asc' },
        predicates: [{ field: 'tag', kind: 'string', operator: 'gte', value: 'a' }] };
      const page = await query(f, same);
      assert.deepEqual(page.records.map(labelOf), ['a']);
      const cursor = page.nextCursor!;
      for (const again of [same, { limit: 1, sort: { direction: 'asc', field: 'tag' },
        predicates: [{ value: 'a', operator: 'gte', kind: 'string', field: 'tag' }] } satisfies Partial<RecordQuery>])
        assert.deepEqual((await query(f, { ...again, cursor })).records.map(labelOf), ['b']);
      for (const change of [{ limit: 2 }, { predicates: [] }, { sort: undefined }, { sort: { field: 'tag', direction: 'desc' } },
        { predicates: [{ field: 'tag', kind: 'string', operator: 'gte', value: 'b' }] }, { cursor: 'made-up' }] as Array<Partial<RecordQuery>>)
        await assert.rejects(query(f, { ...same, cursor, ...change }), { code: 'CURSOR_INVALID' });
      await assert.rejects(poll(f, cursor), { code: 'CURSOR_INVALID' });
    }
  },
  {
    name: 'an event reader at the end keeps its place and later sees only new events',
    async run(f) {
      assert.deepEqual(await poll(f), { events: [], nextCursor: null });
      const first = await put(f, 'first', { label: 'first' });
      const page = await poll(f);
      assert.deepEqual(page.events.map(event => event.recordId), [first.ref.id]);
      assert.ok(page.nextCursor);
      assert.deepEqual(await poll(f, page.nextCursor), { events: [], nextCursor: page.nextCursor });
      const second = await put(f, 'second', { label: 'second' });
      for (const limit of [10, 1])
        assert.deepEqual((await poll(f, page.nextCursor, limit)).events.map(event => event.recordId), [second.ref.id]);
      const unread = await poll(f, undefined, 1);
      assert.deepEqual(unread.events.map(event => event.recordId), [first.ref.id]);
      assert.deepEqual((await poll(f, unread.nextCursor!, 1)).events.map(event => event.recordId), [second.ref.id]);
      await assert.rejects(poll(f, 'made-up'), { code: 'CURSOR_INVALID' });
    }
  }
];

/** Unique values, typed indexes, filters, sorting and cursors over typedDefinition. */
export const queryScenarios: readonly ConformanceScenario[] =
  scenarios.map(scenario => ({ ...scenario, definition: typedDefinition }));
