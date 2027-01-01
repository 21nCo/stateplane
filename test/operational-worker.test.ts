import { MemoryBlobStore } from '@stateplane/storage';
import { describe, expect, it, vi } from 'vitest';

const state = vi.hoisted(() => ({ closed: 0, connected: 0, failClose: false, denyGrants: false, denyCatalog: false, ownsObject: false, denyVector: false, wrongIdentity: false }));
const cell = vi.hoisted(() => ({ pools: 0, ended: 0, poolOptions: [] as unknown[], claims: [] as unknown[][], released: [] as unknown[], stepped: 0, processed: [] as unknown[], reconcileError: undefined as Error | undefined, uploadPages: [] as number[], uploadSteps: [] as number[], uploadError: undefined as Error | undefined, uploadBudgets: [] as number[], sweeps: [] as number[][], erasures: [] as number[][], originals: [] as unknown[], active: 0, peak: 0, poolInstances: [] as { emit(event: string, error: Error): boolean }[], projectors: [] as unknown[], retrievalSteps: [] as unknown[], rebuildSteps: [] as unknown[], analysisSteps: [] as unknown[], analysisLimits: [] as unknown[], analysisError: undefined as Error | undefined, retrievalError: undefined as Error | undefined, skew: 0, lag: {} as Record<string, number>, bounds: [] as [string, number][], hangEnd: false }));
// A simulated step: it takes `cell.lag[step]` ms of the simulated clock, but never past `until`, where its store cuts it short.
const spend = (step: string, until: number) => {
  const cut = Date.now() + (cell.lag[step] ?? 0) > until;
  cell.skew += Math.max(0, Math.min(cell.lag[step] ?? 0, until - Date.now()));
  return cut;
};
vi.mock('@stateplane/postgres', async importOriginal => ({
  CLIENT_READ_TIMEOUT_MS: (await importOriginal<typeof import('@stateplane/postgres')>()).CLIENT_READ_TIMEOUT_MS,
  PostgresAuthority: class {},
  RecordRetrievalProjector: class { constructor(pool: unknown) { cell.projectors.push(pool); } },
  PostgresRetrievalWorker: class {
    async step(options: { budgetMs: number }) { cell.retrievalSteps.push(options); spend('retrieval', Date.now() + options.budgetMs + 1_000); if (cell.retrievalError) throw cell.retrievalError; return {}; }
  },
  PostgresAnalysisWorker: class {
    constructor(_pool: unknown, options: { originConnectionLimit: number }) {
      if (!Number.isSafeInteger(options.originConnectionLimit)) throw new RangeError('Invalid origin connection limit');
      cell.analysisLimits.push(options.originConnectionLimit);
    }
    async step(options: { budgetMs: number }) { cell.analysisSteps.push(options); spend('analysis', Date.now() + options.budgetMs + 1_000); if (cell.analysisError) throw cell.analysisError; return {}; }
  },
  PostgresProjectionGenerations: class {
    async step(options: { budgetMs: number }) { cell.rebuildSteps.push(options); spend('rebuild', Date.now() + options.budgetMs + 1_000); return {}; }
  },
  SourceUploadReconciler: class {
    constructor(sourceCell: { originals: unknown }) { cell.originals.push(sourceCell.originals); }
    async step(limit: number, budgetMs: number) { cell.uploadSteps.push(limit); cell.uploadBudgets.push(budgetMs); spend('upload', Date.now() + budgetMs); if (cell.uploadError) throw cell.uploadError; return cell.uploadPages.shift() ?? 0; }
    async erase(limit: number, budgetMs: number) { cell.erasures.push([limit, budgetMs]); spend('erase', Date.now() + budgetMs); return 0; }
    async sweep(limit: number, budgetMs: number) { cell.sweeps.push([limit, budgetMs]); spend('sweep', Date.now() + budgetMs); return 0; }
  },
  PostgresOutbox: class {
    async claim(_limits: unknown, bound: { deadline: number }) {
      cell.bounds.push(['claim', bound.deadline]);
      if (spend('claim', bound.deadline)) throw new Error('The time budget ended during the transaction');
      return { messages: cell.claims.shift() ?? [], scan: 'whole' };
    }
    async release(messages: unknown[], bound: { deadline: number }) { cell.bounds.push(['release', bound.deadline]); cell.released.push(...messages); return messages.length; }
    async stepReconciliations(_jobs: number, _page: number, bound: { deadline: number }) {
      cell.stepped++; cell.bounds.push(['reconcile', bound.deadline]); spend('reconcile', bound.deadline);
      if (cell.reconcileError) throw cell.reconcileError;
      return 0;
    }
    async process(message: { attempt: number }, projector: unknown) {
      if (!projector) throw new Error('record completion needs the retrieval projector');
      cell.processed.push(message);
      cell.peak = Math.max(cell.peak, ++cell.active);
      await new Promise(resolve => setTimeout(resolve, 1));
      cell.active--;
      if (message.attempt === 9) throw new Error('connection refused');
      return message.attempt === 2 ? 'failed' : 'applied';
    }
  }
}));
vi.mock('pg', async () => { const { EventEmitter } = await import('node:events'); return { default: { Pool: class extends EventEmitter {
  constructor(options: unknown) { super(); cell.pools++; cell.poolOptions.push(options); cell.poolInstances.push(this); }
  async end() { cell.ended++; if (cell.hangEnd) await new Promise(() => {}); } } }, Client: class {
  async connect() { state.connected++; }
  async end() { state.closed++; if (state.failClose) throw new Error('close failed'); }
  async query(sql: string) {
    if (sql.includes('current_database() AS database')) return { rows: [{ database: state.wrongIdentity ? 'other' : 'stateplane_control_dev', role: 'cell_reader', version: 'PostgreSQL 17' }] };
    if (sql.includes('FROM pg_roles')) return { rows: [{ safe_login: true, no_elevated_membership: true,
      no_other_role_membership: true, no_parameter_admin: true,
      no_restricted_catalog_execute: !state.denyCatalog,
      can_connect: true, no_database_create: true,
      can_use_schema: true, no_public_schema_create: !state.denyGrants,
      no_other_schema_create: true, no_owned_objects: !state.ownsObject }] };
    if (sql.includes('::vector')) return { rows: [{ distance: state.denyVector ? 0 : Math.SQRT2 }] };
    throw new Error('unexpected SQL');
  }
} }; });

import worker from '../deployment/workers/operational-verify';
import jobs from '../deployment/workers/jobs';

const env = { AUTHORITY: { connectionString: 'postgres://example/probe' }, PROBE_TOKEN: 'secret',
  STATEPLANE_PROBE_DATABASE: 'stateplane_control_dev', STATEPLANE_PROBE_ROLE: 'cell_reader' };
const request = (token = 'secret') => new Request('https://preview.example/verify', {
  method: 'POST', headers: { authorization: `Bearer ${token}` }
});

const hint = (attempt: number) => ({ eventId: 'evt_00000000-0000-4000-8000-000000000000', attempt });
function batch(bodies: unknown[]) {
  const settled: string[] = [];
  const messages = bodies.map((body, index) => ({ body, ack: () => settled.push(`ack:${index}`), retry: () => settled.push(`retry:${index}`) }));
  return { settled, value: { messages } as never };
}
const jobsEnv = (sendBatch = vi.fn(async () => ({}))) => ({ AUTHORITY: { connectionString: 'postgres://example/cell' },
  PROJECTION_JOBS: { sendBatch }, ORIGINALS: new MemoryBlobStore().adapter, STATEPLANE_ORIGIN_CONNECTION_LIMIT: '5' }) as never;

describe('cell jobs Worker', () => {
  it('fails closed without its authority binding so Cloudflare redelivers the batch', async () => {
    const delivered = batch([hint(1)]);
    await expect(jobs.queue(delivered.value, {} as never)).rejects.toThrow('Cell authority binding is missing');
    await expect(jobs.scheduled({} as never, {} as never)).rejects.toThrow('Cell authority binding is missing');
    expect(delivered.settled).toEqual([]);
  });

  it('bounds client reads past every server bound, so only a lost session hits the read timeout', async () => {
    const actual = await vi.importActual<typeof import('@stateplane/postgres')>('@stateplane/postgres');
    // The server ends a statement by the request budget and a stalled apply 5 s after it.
    const serverBound = new actual.PostgresAuthority({ connect: async () => { throw new Error('unused'); } } as never, 1)
      .requestBudgetMs + 5_000;
    await jobs.queue(batch([]).value, jobsEnv());
    const { query_timeout: readTimeout } = cell.poolOptions.at(-1) as { query_timeout: number };
    expect(readTimeout).toBe(actual.CLIENT_READ_TIMEOUT_MS);
    expect(readTimeout).toBeGreaterThan(serverBound);
  });

  it('survives an idle pooled session error instead of throwing from the pool emitter', async () => {
    await jobs.queue(batch([]).value, jobsEnv());
    expect(() => cell.poolInstances.at(-1)!.emit('error', new Error('idle session terminated'))).not.toThrow();
  });

  it('acks settled and malformed hints and redelivers only infrastructure failures', async () => {
    const before = { ended: cell.ended, pools: cell.pools };
    const delivered = batch([hint(1), { eventId: 'evt_x', attempt: 1 }, hint(2), hint(9)]);
    await jobs.queue(delivered.value, jobsEnv());
    expect(delivered.settled.sort()).toEqual(['ack:0', 'ack:1', 'ack:2', 'retry:3']);
    expect(cell.processed).toEqual([hint(1), hint(2), hint(9)]);
    expect([cell.pools - before.pools, cell.ended - before.ended]).toEqual([1, 1]);
  });

  it('sends leased hints as plain bodies until nothing is due and releases the batch when the Queue rejects it', async () => {
    cell.claims = [[hint(1)], [hint(3)]];
    const sendBatch = vi.fn(async () => ({}));
    await jobs.scheduled({} as never, jobsEnv(sendBatch));
    expect(sendBatch.mock.calls).toEqual([[[{ body: hint(1) }]], [[{ body: hint(3) }]]]);
    expect([cell.claims, cell.released, cell.stepped]).toEqual([[], [], 1]);
    const ended = cell.ended;
    cell.claims = [[hint(1)]];
    await expect(jobs.scheduled({} as never, jobsEnv(vi.fn(async () => { throw new Error('queue unavailable'); }))))
      .rejects.toThrow('Projection dispatch released 1 leases');
    expect([cell.released, cell.stepped, cell.ended - ended]).toEqual([[hint(1)], 2, 1]);
  });

  it('reports a failed Queue send and a failed reconciliation together, alone or apart, and always ends the pool', async () => {
    const tick = async (send: Error | undefined, reconcile: Error | undefined) => {
      cell.claims = [[hint(1)]]; cell.released = []; cell.reconcileError = reconcile;
      const ended = cell.ended;
      try {
        const error = await jobs.scheduled({} as never, jobsEnv(vi.fn(async () => { if (send) throw send; return {}; })))
          .then(() => undefined, (thrown: unknown) => thrown);
        return { error: error as (Error & { cause?: unknown }) | undefined, released: cell.released, ended: cell.ended - ended };
      } finally { cell.reconcileError = undefined; }
    };
    const queue = new Error('queue unavailable');
    const reconcile = new Error('reconcile statement timeout');
    const both = await tick(queue, reconcile);
    expect([both.error?.message, both.released, both.ended]).toEqual(['Projection dispatch released 1 leases', [hint(1)], 1]);
    expect(both.error?.cause).toBeInstanceOf(AggregateError);
    expect((both.error?.cause as AggregateError).errors).toEqual([queue, reconcile]);
    const sendOnly = await tick(queue, undefined);
    expect([sendOnly.error?.message, sendOnly.error?.cause, sendOnly.released, sendOnly.ended])
      .toEqual(['Projection dispatch released 1 leases', queue, [hint(1)], 1]);
    const reconcileOnly = await tick(undefined, reconcile);
    expect([reconcileOnly.error, reconcileOnly.released, reconcileOnly.ended]).toEqual([reconcile, [], 1]);
  });

  it('settles ended upload attempts after projection work, page by page, and reports their failure with the tick', async () => {
    cell.claims = []; cell.uploadSteps = []; cell.uploadBudgets = []; cell.sweeps = []; cell.erasures = []; cell.uploadPages = [25, 25, 3];
    await jobs.scheduled({} as never, jobsEnv());
    expect(cell.uploadSteps).toEqual([25, 25, 25]);
    // Each step gets what remains of the 5 s allocation, and one sweep page follows within its own 5 s.
    expect(cell.uploadBudgets.every((budget, i) => budget > 0 && budget <= 5_000 && (i === 0 || budget <= cell.uploadBudgets[i - 1]))).toBe(true);
    expect(cell.erasures).toEqual([[25, 5_000]]);
    expect(cell.sweeps).toEqual([[100, 5_000]]);
    cell.uploadSteps = []; cell.uploadPages = [0];
    await jobs.scheduled({} as never, jobsEnv());
    expect(cell.uploadSteps).toEqual([25]);
    const uploads = new Error('R2 delete failed');
    const reconcile = new Error('reconcile statement timeout');
    cell.uploadError = uploads;
    try {
      await expect(jobs.scheduled({} as never, jobsEnv())).rejects.toBe(uploads);
      cell.reconcileError = reconcile;
      const both = await jobs.scheduled({} as never, jobsEnv()).then(() => undefined, (error: unknown) => error);
      expect((both as AggregateError).errors).toEqual([reconcile, uploads]);
      cell.claims = [[hint(1)]]; cell.released = [];
      const send = await jobs.scheduled({} as never, jobsEnv(vi.fn(async () => { throw new Error('queue unavailable'); })))
        .then(() => undefined, (error: unknown) => error as Error & { cause?: unknown });
      expect(send?.message).toBe('Projection dispatch released 1 leases');
      expect(((send?.cause as AggregateError).errors).slice(1)).toEqual([reconcile, uploads]);
    } finally { cell.uploadError = undefined; cell.reconcileError = undefined; }
  });

  it('projects source and claim work within 8 s and reports a failed claim with the tick', async () => {
    cell.claims = []; cell.retrievalSteps = []; cell.sweeps = [];
    await jobs.scheduled({} as never, jobsEnv());
    expect([cell.sweeps.length, cell.retrievalSteps]).toEqual([1, [{ budgetMs: 8_000 }]]);
    const claim = new Error('retrieval claim statement timeout');
    cell.retrievalError = claim;
    try { await expect(jobs.scheduled({} as never, jobsEnv())).rejects.toBe(claim); }
    finally { cell.retrievalError = undefined; }
    expect(cell.retrievalSteps).toHaveLength(2);
  });

  it('advances analysis jobs last, within 5 s on the cell\'s analytical slots, and reports a missing limit with the tick', async () => {
    cell.claims = []; cell.analysisSteps = []; cell.analysisLimits = []; cell.retrievalSteps = [];
    await jobs.scheduled({} as never, jobsEnv());
    expect([cell.analysisLimits, cell.analysisSteps]).toEqual([[5], [{ budgetMs: 5_000 }]]);
    const failed = new Error('analysis page statement timeout');
    cell.analysisError = failed;
    try { await expect(jobs.scheduled({} as never, jobsEnv())).rejects.toBe(failed); }
    finally { cell.analysisError = undefined; }
    // Without the limit only the analysis step fails; every other step still ran on that tick.
    cell.retrievalSteps = [];
    const unconfigured = { ...(jobsEnv() as Record<string, unknown>), STATEPLANE_ORIGIN_CONNECTION_LIMIT: undefined } as never;
    await expect(jobs.scheduled({} as never, unconfigured)).rejects.toThrow('Invalid origin connection limit');
    expect([cell.retrievalSteps.length, cell.analysisSteps.length]).toEqual([1, 2]);
  });

  it('gives every step its whole budget on every tick, however busy the earlier steps, and ends each tick inside its minute', async () => {
    // A simulated clock: each mocked step takes `cell.lag[step]` ms, cut at the hard end its store or budget sets.
    const real = Date.now.bind(Date);
    const clock = vi.spyOn(Date, 'now').mockImplementation(() => real() + cell.skew);
    const near = (value: number, expected: number) => value <= expected && value > expected - 500;
    try {
      // Every step stalls on every tick: a claim and a reconciliation transaction that never finish, uploads,
      // erasure, sweep and the retrieval step using all of their time.
      cell.lag = { claim: 1e9, reconcile: 1e9, upload: 1e9, erase: 1e9, sweep: 1e9, retrieval: 1e9, analysis: 1e9 };
      for (let tick = 0; tick < 3; tick++) {
        cell.claims = []; cell.uploadPages = []; cell.uploadBudgets = []; cell.erasures = []; cell.sweeps = []; cell.retrievalSteps = [];
        cell.rebuildSteps = []; cell.analysisSteps = []; cell.bounds = []; cell.skew = 0;
        const start = Date.now();
        await jobs.scheduled({} as never, jobsEnv());
        // The claim is bounded by the end of dispatch's 15 s and the reconciliation transaction by its 7 s after.
        const after = (ms: number, expected: number) => ms >= expected && ms < expected + 500;
        expect(cell.bounds.map(([step, deadline]) => [step, after(deadline - start, step === 'claim' ? 15_000 : 22_000)]))
          .toEqual([['claim', true], ['reconcile', true]]);
        expect(cell.uploadBudgets.map(ms => near(ms, 5_000))).toEqual([true]);
        expect(cell.erasures.map(([, ms]) => near(ms, 5_000))).toEqual([true]);
        expect(cell.sweeps.map(([, ms]) => near(ms, 5_000))).toEqual([true]);
        // The retrieval step keeps its whole 8 s: well above an item's 1 s minimum plus its claim.
        expect((cell.retrievalSteps as { budgetMs: number }[]).map(({ budgetMs }) => near(budgetMs, 8_000))).toEqual([true]);
        // Live work used it all, so no rebuild runs.
        expect(cell.rebuildSteps).toEqual([]);
        // Analysis jobs run last, in what the tick leaves: their 5 s less the retrieval step's 1 s settle.
        expect((cell.analysisSteps as { budgetMs: number }[]).map(({ budgetMs }) => near(budgetMs, 4_000))).toEqual([true]);
        // Steps end by 50 s, plus the analysis step's 1 s cleanup: inside the minute, before the next tick.
        expect(Date.now() - start).toBeLessThanOrEqual(51_500);
      }
    } finally { clock.mockRestore(); cell.skew = 0; cell.lag = {}; }
  });

  it('advances projection rebuilds in what live retrieval work leaves of its 8 s, and skips them under 2 s', async () => {
    const real = Date.now.bind(Date);
    const clock = vi.spyOn(Date, 'now').mockImplementation(() => real() + cell.skew);
    const near = (value: number, expected: number) => value <= expected && value > expected - 500;
    try {
      for (const [lag, expected] of [[0, 8_000], [5_000, 3_000], [6_500, null]] as const) {
        cell.claims = []; cell.retrievalSteps = []; cell.rebuildSteps = []; cell.skew = 0;
        cell.lag = { retrieval: lag, rebuild: 1e9 };
        const start = Date.now();
        await jobs.scheduled({} as never, jobsEnv());
        const budgets = (cell.rebuildSteps as { budgetMs: number }[]).map(({ budgetMs }) => budgetMs);
        expect(expected === null ? budgets : budgets.map(ms => near(ms, expected))).toEqual(expected === null ? [] : [true]);
        // A rebuild using all its time still ends the tick inside its minute.
        expect(Date.now() - start).toBeLessThanOrEqual(51_500);
      }
    } finally { clock.mockRestore(); cell.skew = 0; cell.lag = {}; }
  });

  it('abandons a Queue send still running at dispatch\'s end, keeping its leases, and a teardown that hangs, ending its open sessions', async () => {
    vi.useFakeTimers();
    try {
      cell.claims = [[hint(1)]]; cell.released = []; cell.retrievalSteps = []; cell.bounds = []; cell.hangEnd = true;
      const start = Date.now();
      let settled: unknown = 'running';
      // The send and the pool's teardown never finish.
      const tick = jobs.scheduled({} as never, jobsEnv(vi.fn(() => new Promise<never>(() => {}))))
        .then(() => undefined, (error: unknown) => error);
      void tick.then(value => { settled = value; });
      // A session still checked out when teardown is given up, and one the pool already removed.
      const session = () => ({ end: vi.fn(async () => {}), connection: { stream: { destroy: vi.fn() } } });
      const [open, removed] = [session(), session()];
      const pool = cell.poolInstances.at(-1) as unknown as { emit(event: string, client: unknown): boolean };
      for (const client of [open, removed]) pool.emit('connect', client);
      pool.emit('remove', removed);
      await vi.advanceTimersByTimeAsync(14_999);
      expect([settled, cell.retrievalSteps]).toEqual(['running', []]);
      await vi.advanceTimersByTimeAsync(1);
      // The later steps ran on; only teardown is left, and it is given up after 5 s.
      expect(cell.retrievalSteps).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(4_999);
      expect([settled, open.end.mock.calls.length]).toEqual(['running', 0]);
      await vi.advanceTimersByTimeAsync(1);
      // Then every session still open is ended and its socket destroyed; a removed one is left alone.
      expect([open.end.mock.calls.length, open.connection.stream.destroy.mock.calls.length,
        removed.end.mock.calls.length, removed.connection.stream.destroy.mock.calls.length]).toEqual([1, 1, 0, 0]);
      const error = await tick as Error & { cause?: Error };
      expect([error.message, error.cause?.name, cell.released]).toEqual(['Projection dispatch released 0 leases',
        'DispatchDeadlineError', []]);
      expect(Date.now() - start).toBe(20_000);
    } finally { vi.useRealTimers(); cell.hangEnd = false; }
  });

  it('fails a tick closed without its originals binding, before opening the pool', async () => {
    const pools = cell.pools;
    const env = { AUTHORITY: { connectionString: 'postgres://example/cell' }, PROJECTION_JOBS: { sendBatch: vi.fn() } } as never;
    await expect(jobs.scheduled({} as never, env)).rejects.toThrow('Cell originals binding is missing');
    expect(cell.pools).toBe(pools);
  });

  it('holds one pooled connection per invocation and processes a batch one item at a time', async () => {
    cell.peak = 0;
    await jobs.queue(batch([hint(1), hint(3), hint(5)]).value, jobsEnv());
    expect((cell.poolOptions.at(-1) as { max: number }).max).toBe(1);
    expect(cell.peak).toBe(1);
    await jobs.scheduled({} as never, jobsEnv());
    expect((cell.poolOptions.at(-1) as { max: number }).max).toBe(1);
  });
});

describe('operational Worker connection proof', () => {
  it('returns success only after the SQL client closes', async () => {
    state.closed = 0; state.connected = 0; state.failClose = false;
    const success = await worker.fetch(request(), env as never);
    expect(success.status).toBe(200);
    expect(success.headers.get('Cache-Control')).toBe('no-store');
    expect(await success.json()).toMatchObject({ ok: true, database: 'stateplane_control_dev', pgvector: true });
    expect(state.closed).toBe(1);
    state.failClose = true;
    const failed = await worker.fetch(request(), env as never);
    expect(failed.status).toBe(500);
    expect(failed.headers.get('Cache-Control')).toBe('no-store');
    expect(await failed.json()).toEqual({ ok: false });
    expect(state.closed).toBe(2);
  });

  it('rejects bad authorization before opening a connection', async () => {
    state.connected = 0; state.failClose = false;
    expect((await worker.fetch(request('wrong'), env as never)).status).toBe(403);
    expect(state.connected).toBe(0);
    expect((await worker.fetch(new Request('https://preview.example/other', { method: 'POST' }), env as never)).status).toBe(404);
    expect((await worker.fetch(new Request('https://preview.example/verify'), env as never)).status).toBe(404);
    expect(state.connected).toBe(0);
  });

  it('fails closed for wrong SQL identity, excessive grants and broken pgvector', async () => {
    for (const key of ['wrongIdentity', 'denyGrants', 'denyCatalog', 'ownsObject', 'denyVector'] as const) {
      state[key] = true;
      try {
        const response = await worker.fetch(request(), env as never);
        expect(response.status).toBe(500);
        expect(response.headers.get('Cache-Control')).toBe('no-store');
      } finally { state[key] = false; }
    }
  });
});
