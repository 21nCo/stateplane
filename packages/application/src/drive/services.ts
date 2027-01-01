import { grepBounds } from '@stateplane/contracts';
import { TransportFailure } from '../errors.js';
import { defaultDriveBounds } from './deps.js';
import type { Command, DriveDeps, DriveOptions } from './deps.js';
import type { DriveServices } from './service.js';
import { driveName } from './names.js';
import { appendDriveEvent, assertDriveLocks, driveText, withDriveMutation } from './mutation.js';
import { createDriveRoots } from './roots.js';
import { createDriveTree } from './tree.js';
import { createDriveWrite } from './write.js';
import { createDriveMove } from './move.js';
import { createDriveRead } from './read.js';
import { createDriveFeed } from './feed.js';
import { createDriveLocks } from './locks.js';
import { createDriveUploads } from './uploads.js';
import { failStalledUploads, verifyUpload } from './verify.js';
import { createDriveGrep } from './grep.js';

function invalid(): never { throw new TransportFailure('INVALID_ARGUMENT'); }

export function createDriveDeps(options: DriveOptions): DriveDeps {
  const cursors = options.cursors ?? options.store;
  if (!('seal' in cursors && 'open' in cursors && typeof cursors.seal === 'function' &&
    typeof cursors.open === 'function')) invalid();
  const bounds = Object.freeze({ ...defaultDriveBounds, ...options.bounds });
  const scan = Object.freeze({ ...grepBounds, ...options.grepBounds });
  for (const n of [...Object.values(bounds), ...Object.values(scan)])
    if (!Number.isSafeInteger(n) || n <= 0) invalid();
  for (const key of Object.keys(grepBounds) as (keyof typeof grepBounds)[])
    if (scan[key] > grepBounds[key]) invalid();
  if (bounds.chunkBytes !== defaultDriveBounds.chunkBytes || bounds.minPartBytes < defaultDriveBounds.minPartBytes ||
    bounds.partBytes < bounds.minPartBytes || bounds.maxParts > defaultDriveBounds.maxParts) invalid();
  const hooks: DriveDeps['hooks'] = { withDriveMutation, assertDriveLocks, appendDriveEvent,
    verifyUpload: (sessionId, fence, signal) => verifyUpload(deps, sessionId, fence, signal),
    failStalledUploads: signal => failStalledUploads(deps, signal) };
  const deps: DriveDeps = Object.freeze({
    ...options, cursors: cursors as DriveDeps['cursors'], now: options.now ?? Date.now,
    id: options.id ?? (() => crypto.randomUUID()), token: options.token ?? (() => crypto.randomUUID()),
    hooks: Object.freeze(hooks), bounds, grepBounds: scan
  });
  return deps;
}

function revision(n: unknown): number {
  if (typeof n !== 'number' || !Number.isSafeInteger(n) || n < 1) invalid();
  return n;
}

function fields(value: unknown, allowed: readonly string[]): void {
  if (!value || typeof value !== 'object' || Array.isArray(value) ||
    ![Object.prototype, null].includes(Object.getPrototypeOf(value))) invalid();
  for (const name of Reflect.ownKeys(value)) {
    const d = Object.getOwnPropertyDescriptor(value, name);
    if (typeof name !== 'string' || !allowed.includes(name) || !d?.enumerable || !Object.hasOwn(d, 'value')) invalid();
  }
}

const parent = (id: unknown) => id === null ? null : driveText(id);
const lock = (token: unknown) => token === undefined ? {} : { lockToken: driveText(token, 1024) };

function validate(input: Command): Command {
  if (!input || typeof input !== 'object') invalid();
  const op = Object.getOwnPropertyDescriptor(input, 'op')?.value;
  const common = ['op', 'collectionId', 'idempotencyKey', 'lockToken'];
  const existing = ['nodeId', 'expectedRevision'];
  switch (op) {
    case 'mkdir': fields(input, [...common, 'parentId', 'name']); break;
    case 'create': fields(input, [...common, 'parentId', 'name', 'blob']); break;
    case 'write': fields(input, [...common, ...existing, 'blob']); break;
    case 'rename': fields(input, [...common, ...existing, 'name']); break;
    case 'delete': case 'restore': fields(input, [...common, ...existing]); break;
    case 'move': case 'copy':
      fields(input, [...common, ...existing, 'to', 'name', 'overwrite', 'destinationLockToken']); break;
    default: invalid();
  }
  const cmd = { ...input };
  if (cmd.op !== op) invalid();
  const base = { collectionId: driveText(cmd.collectionId), idempotencyKey: driveText(cmd.idempotencyKey, 256),
    ...lock(cmd.lockToken) };
  if ((cmd.op === 'create' || cmd.op === 'write') && (!cmd.blob || typeof cmd.blob !== 'object')) invalid();
  if (cmd.op === 'create' || cmd.op === 'mkdir') {
    const child = { ...base, name: driveName(cmd.name), parentId: parent(cmd.parentId) };
    return cmd.op === 'create' ? { ...child, op: cmd.op, blob: cmd.blob } : { ...child, op: cmd.op };
  }
  const source = { ...base, nodeId: driveText(cmd.nodeId), expectedRevision: revision(cmd.expectedRevision) };
  switch (cmd.op) {
    case 'write': return { ...source, op: cmd.op, blob: cmd.blob };
    case 'rename': return { ...source, op: cmd.op, name: driveName(cmd.name) };
    case 'delete': case 'restore': return { ...source, op: cmd.op };
    case 'move': case 'copy': {
      fields(cmd.to, ['collectionId', 'parentId']);
      const to = { collectionId: driveText(cmd.to.collectionId), parentId: parent(cmd.to.parentId) };
      const dest = cmd.overwrite;
      if (dest !== undefined) fields(dest, ['nodeId', 'expectedRevision']);
      return { ...source, op: cmd.op, to, name: driveName(cmd.name),
        ...(cmd.destinationLockToken === undefined ? {} : { destinationLockToken: driveText(cmd.destinationLockToken, 1024) }),
        ...(dest === undefined ? {} : { overwrite: { nodeId: driveText(dest.nodeId),
          expectedRevision: revision(dest.expectedRevision) } }) };
    }
  }
}

export function createDriveServices(deps: DriveDeps): DriveServices {
  const { mkdir, list, stat, resolve } = createDriveTree(deps);
  const move = createDriveMove(deps);
  const mutate: DriveServices['mutate'] = async (a, s, input) => {
    const cmd = validate(input);
    switch (cmd.op) {
      case 'mkdir': return mkdir(a, s, cmd);
      case 'move': case 'copy': return move(a, s, cmd);
      default: return files.mutateFile(a, s, cmd);
    }
  };
  const files = createDriveWrite(deps, mutate);
  const reads = createDriveRead(deps);
  return Object.freeze({
    ...createDriveRoots(deps), list, stat, resolve, mutate, write: files.write, ...reads,
    changes: createDriveFeed(deps), ...createDriveLocks(deps), driveUploads: createDriveUploads(deps),
    grep: createDriveGrep(deps)
  });
}
