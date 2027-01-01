import { strict as assert } from 'node:assert';
import { mutateRecord, replayRecord, type EngineTx, type Receipt } from '@stateplane/engine';
import type { EngineFixture } from '../conformance.js';

export type Command = Record<string, unknown>;

export async function write(f: EngineFixture, command: Command, operation = mutateRecord): Promise<Receipt> {
  const scope = await f.admit(operation === replayRecord ? 'replay' : 'write');
  const result = await f.store.transaction(scope, async tx => {
    const handle = await operation(tx, f.collection, JSON.stringify(command));
    assert.throws(() => handle.committed(), { code: 'RECEIPT_PENDING' });
    return handle;
  });
  return result.committed();
}
export async function read<T>(f: EngineFixture, run: (tx: EngineTx) => Promise<T>) {
  return f.store.transaction(await f.admit('read'), run);
}
