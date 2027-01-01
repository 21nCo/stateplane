import type { DriveNode } from '@stateplane/contracts';
import { TransportFailure } from '../errors.js';
import { driveScope, type DriveDeps, type MutationHandler } from './deps.js';
import { appendDriveHistory, driveDigest, driveText, driveTokenDigest } from './mutation.js';
import { driveName, drivePath } from './names.js';
import type { DriveServices } from './service.js';

function missing(): never { throw new TransportFailure('NOT_FOUND'); }
const parent = (id: string | null) => id === null ? null : driveText(id);
const read = (collectionId: string) => [{ collectionId, capability: 'files:read' }] as const;

export function createDriveTree(deps: DriveDeps): Pick<DriveServices, 'list' | 'stat' | 'resolve'> &
  { mkdir: MutationHandler<'mkdir'> } {
  return {
    async list(a, s, input, cursor, deleted = false) {
      const collectionId = driveText(input?.collectionId);
      const parentId = parent(input.parentId);
      if (typeof deleted !== 'boolean') throw new TransportFailure('INVALID_ARGUMENT');
      return deps.store.transaction(driveScope(deps, a, s, read(collectionId), 'read'),
        tx => tx.list({ collectionId, parentId }, deleted, cursor));
    },
    async stat(a, s, input) {
      const collectionId = driveText(input?.collectionId);
      const nodeId = driveText(input.nodeId);
      return deps.store.transaction(driveScope(deps, a, s, read(collectionId), 'read'),
        async tx => await tx.node({ collectionId, nodeId }) ?? missing());
    },
    async resolve(a, s, id, path) {
      const collectionId = driveText(id);
      const segments = drivePath(path);
      if (!segments.length) throw new TransportFailure('INVALID_ARGUMENT');
      return deps.store.transaction(driveScope(deps, a, s, read(collectionId), 'read'), async tx => {
        const root = await tx.root(collectionId) ?? missing();
        if (!root.reserved) drivePath([root.name, ...segments]);
        let node = await tx.child({ collectionId, parentId: null, nameKey: segments[0] }) ?? missing();
        for (const nameKey of segments.slice(1)) {
          if (node.kind !== 'folder') missing();
          node = await tx.child({ collectionId, parentId: node.nodeId, nameKey }) ?? missing();
        }
        return node;
      });
    },
    async mkdir(a, s, cmd) {
      const { collectionId, parentId, lockToken, idempotencyKey } = cmd;
      const name = driveName(cmd.name);
      const target = { collectionId, parentId, nameKey: name };
      const scope = driveScope(deps, a, s, [{ collectionId, capability: 'files:write' }], 'replay');
      return deps.store.transaction(scope, async tx => {
        const lockDigest = lockToken === undefined ? null : await driveTokenDigest(lockToken);
        const operation = 'mkdir';
        const requestDigest = await driveDigest({ operation, collectionId, parentId, name, lockDigest });
        return deps.hooks.withDriveMutation(tx, { operation, idempotencyKey, sourceCollectionId: collectionId,
          destinationCollectionId: null, requestDigest }, async () => {
          const root = await tx.root(collectionId) ?? missing();
          if (root.reserved) throw new TransportFailure('INVALID_ARGUMENT');
          const ancestors = await tx.ancestors({ collectionId, parentId });
          drivePath([root.name, ...ancestors.map(n => n.name), name]);
          await deps.hooks.assertDriveLocks(tx, [target], lockToken);
          if (await tx.child(target)) throw new TransportFailure('ALREADY_EXISTS');
          const nodeId = driveText(deps.id());
          const now = new Date(await tx.now()).toISOString();
          const node: DriveNode = { collectionId, nodeId, parentId, name, kind: 'folder', state: 'folder',
            revision: 1, headVersion: null, verifiedVersion: null, sha256: null, bytes: null, mimeType: null,
            createdAt: now, updatedAt: now, deletedAt: null };
          await tx.saveNode(node, null);
          if (lockDigest !== null) await tx.bindLock(target, { collectionId, nodeId }, lockDigest);
          const eventId = deps.id();
          await appendDriveHistory(tx, node, eventId);
          await deps.hooks.appendDriveEvent(tx, { eventId, operation, collectionId, nodeId, revision: 1,
            oldParentId: null, oldName: null, newParentId: parentId, newName: name });
          return { collectionId, nodeId, beforeRevision: null, revision: 1, version: null, sha256: null };
        });
      });
    }
  };
}
