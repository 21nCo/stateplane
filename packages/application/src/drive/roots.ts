import type { DriveRoot } from '@stateplane/contracts';
import { TransportFailure } from '../errors.js';
import { driveScope, type DriveDeps } from './deps.js';
import { appendDriveHistory, assertDriveRevision, driveDigest, driveText } from './mutation.js';
import { driveName } from './names.js';
import type { DriveServices, RootCommand } from './service.js';

function invalid(): never { throw new TransportFailure('INVALID_ARGUMENT'); }

function parse(input: RootCommand): {
  name: string | null; idempotencyKey: string;
} & ({ op: 'create_root'; expectedRevision: null } |
     { op: 'rename_root' | 'delete_root' | 'restore_root'; collectionId: string; expectedRevision: number }) {
  if (!input || typeof input !== 'object' || Array.isArray(input) ||
      ![Object.prototype, null].includes(Object.getPrototypeOf(input))) invalid();
  const op = Object.getOwnPropertyDescriptor(input, 'op')?.value;
  if (!['create_root', 'rename_root', 'delete_root', 'restore_root'].includes(op)) invalid();
  const fields = ['op', 'idempotencyKey'];
  if (op !== 'create_root') fields.push('collectionId', 'expectedRevision', 'lockToken');
  if (op === 'create_root' || op === 'rename_root') fields.push('name');
  for (const key of Reflect.ownKeys(input)) {
    const field = Object.getOwnPropertyDescriptor(input, key);
    if (typeof key !== 'string' || !fields.includes(key) || !field?.enumerable || !Object.hasOwn(field, 'value')) invalid();
  }
  const cmd = { ...input };
  if (cmd.op !== op) invalid();
  const idempotencyKey = driveText(cmd.idempotencyKey, 256);
  const name = cmd.op === 'create_root' || cmd.op === 'rename_root' ? driveName(cmd.name) : null;
  if (cmd.op === 'create_root') return { op: cmd.op, name, idempotencyKey, expectedRevision: null };
  if (!Number.isSafeInteger(cmd.expectedRevision) || cmd.expectedRevision < 1) invalid();
  // Depth-zero locks address nodes and absent children only. No token can match a root.
  if (cmd.lockToken !== undefined) throw new TransportFailure('LOCKED');
  return { op: cmd.op, collectionId: driveText(cmd.collectionId), name, idempotencyKey,
    expectedRevision: cmd.expectedRevision };
}

export function createDriveRoots(deps: DriveDeps): Pick<DriveServices, 'roots' | 'driveRoots'> {
  return {
    async roots(a, s, cursor, deleted = false) {
      if (typeof deleted !== 'boolean') invalid();
      return deps.store.transaction(driveScope(deps, a, s, [], 'read'), tx => tx.roots(deleted, cursor));
    },
    async driveRoots(a, s, input) {
      const cmd = parse(input);
      const { op: operation, name, idempotencyKey, expectedRevision } = cmd;
      const collectionId = cmd.op === 'create_root' ? driveText(deps.id()) : cmd.collectionId;
      const scope = driveScope(deps, a, s, operation === 'create_root' ? [] :
        [{ collectionId, capability: 'files:admin' }], 'replay');
      return deps.store.transaction(scope, async tx => {
        if (operation === 'create_root' && !tx.scope.owner) throw new TransportFailure('FORBIDDEN');
        const requestDigest = await driveDigest(operation === 'create_root' ? { operation, name } :
          { operation, collectionId, name, expectedRevision });
        return deps.hooks.withDriveMutation(tx, { operation, sourceCollectionId: collectionId,
          destinationCollectionId: null, idempotencyKey, requestDigest }, async () => {
          const prior = operation === 'create_root' ? null : await tx.root(collectionId, operation === 'restore_root');
          if (operation !== 'create_root' && !prior) throw new TransportFailure('NOT_FOUND');
          if (prior?.reserved) throw new TransportFailure('FORBIDDEN');
          assertDriveRevision(prior, expectedRevision);
          const now = new Date(await tx.now()).toISOString();
          const root: DriveRoot = { collectionId, reserved: false, name: name ?? prior!.name,
            createdAt: prior?.createdAt ?? now, updatedAt: now, revision: (expectedRevision ?? 0) + 1,
            deletedAt: operation === 'delete_root' ? now : null };
          // saveRoot checks the shared namespace and the complete live subtree under the fence.
          await tx.saveRoot(root, expectedRevision);
          const eventId = deps.id();
          await appendDriveHistory(tx, root, eventId);
          await deps.hooks.appendDriveEvent(tx, { eventId, operation, collectionId, nodeId: null,
            revision: root.revision, oldParentId: null, newParentId: null,
            oldName: prior?.name ?? null, newName: root.deletedAt ? null : root.name });
          return { collectionId, nodeId: null, revision: root.revision, beforeRevision: expectedRevision,
            version: null, sha256: null };
        });
      });
    }
  };
}
