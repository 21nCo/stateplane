import type { DriveNode, NodeRef } from '@stateplane/contracts';
import { TransportFailure } from '../errors.js';
import { driveScope, type DriveDeps, type MutationHandler } from './deps.js';
import {
  appendDriveHistory, assertDriveRevision, driveAccess, driveDigest, driveText, driveTokenDigest
} from './mutation.js';
import type { DriveTx } from './port.js';
import type { DriveIntent, DriveResult, NamedChild, NewDriveEvent } from './types.js';

type Transfer = Parameters<MutationHandler<'move' | 'copy'>>[2];

const ref = ({ collectionId, nodeId }: NodeRef): NodeRef => ({ collectionId, nodeId });
const path = ({ collectionId, parentId, name }: DriveNode): NamedChild => ({ collectionId, parentId, nameKey: name });

async function destination(tx: DriveTx, cmd: Transfer, source: DriveNode, sameCollection: boolean) {
  const root = await tx.root(cmd.to.collectionId);
  if (!root) throw new TransportFailure('NOT_FOUND');
  if (root.reserved && (source.kind !== 'file' || cmd.to.parentId !== null))
    throw new TransportFailure('INVALID_ARGUMENT');
  if (sameCollection && cmd.to.parentId === source.nodeId) throw new TransportFailure('INVALID_ARGUMENT');
  const ancestors = await tx.ancestors(cmd.to);
  if (sameCollection && ancestors.some(n => n.nodeId === source.nodeId))
    throw new TransportFailure('INVALID_ARGUMENT');
  const name = { ...cmd.to, nameKey: cmd.name };
  const existing = await tx.child(name);
  // Replacing an ancestor would also hide the source, even for a copy.
  if (existing && sameCollection) {
    if (existing.nodeId === source.nodeId) throw new TransportFailure('INVALID_ARGUMENT');
    if (cmd.overwrite && existing.kind === 'folder' &&
      (await tx.ancestors(path(source))).some(n => n.nodeId === existing.nodeId))
      throw new TransportFailure('INVALID_ARGUMENT');
  }
  const segments = [...(root.reserved ? [] : [root.name]), ...ancestors.map(n => n.name), cmd.name];
  return { name, existing, segments };
}

function checkOverwrite(existing: DriveNode | null, overwrite: Transfer['overwrite']) {
  if (!overwrite) {
    if (existing) throw new TransportFailure('ALREADY_EXISTS');
    return;
  }
  if (existing?.nodeId !== overwrite.nodeId) throw new TransportFailure('REVISION_CONFLICT');
  assertDriveRevision(existing, overwrite.expectedRevision);
}

async function tombstone(tx: DriveTx, node: DriveNode, eventId: string, now: string) {
  const deleted = { ...node, revision: node.revision + 1, updatedAt: now, deletedAt: now };
  await tx.saveNode(deleted, node.revision);
  await appendDriveHistory(tx, deleted, eventId);
  return deleted;
}

async function copyNode(tx: DriveTx, source: DriveNode, target: NodeRef, parentId: string | null,
  name: string, now: string, moving: boolean): Promise<DriveNode> {
  const base = { ...target, parentId, name, revision: 1, createdAt: now, updatedAt: now, deletedAt: null };
  if (source.kind === 'folder') {
    const folder = { ...source, ...base };
    await tx.saveNode(folder, null);
    return folder;
  }

  // Copies see ordinary readable content. Never strand an in-flight upload by moving its source away.
  if (source.state === 'pending' && (moving || source.verifiedVersion === null))
    throw Object.assign(new TransportFailure('VERSION_PENDING', true),
      { details: { version: source.headVersion, retryAfterSeconds: 5 } });
  if (source.verifiedVersion === null)
    throw Object.assign(new TransportFailure('VERSION_FAILED'), { details: { version: source.headVersion } });
  const version = await tx.version(ref(source), source.verifiedVersion);
  if (version?.state !== 'verified' || !version.verifiedAt) throw new TransportFailure('CONFLICT');
  const { sha256, bytes, mimeType } = version;
  const file: DriveNode = { ...base, kind: 'file', state: 'verified', headVersion: 1, verifiedVersion: 1,
    sha256, bytes, mimeType };
  await tx.saveNode(file, null);
  await tx.appendVersion({ ...target, version: 1, state: 'verified', sha256, bytes, mimeType, sessionId: null,
    createdBy: tx.scope.principalId, createdAt: now, verifiedAt: now });
  return file;
}

async function copyTree(deps: DriveDeps, tx: DriveTx, cmd: Transfer, nodes: DriveNode[], eventId: string, now: string) {
  const copies = new Map<string, string>();
  let top: DriveNode | undefined;
  for (const node of nodes) {
    const first = node.nodeId === cmd.nodeId;
    const parentId = first ? cmd.to.parentId : node.parentId === null ? undefined : copies.get(node.parentId);
    if (parentId === undefined || copies.has(node.nodeId)) throw new TransportFailure('CONFLICT');
    const target = { collectionId: cmd.to.collectionId, nodeId: driveText(deps.id()) };
    const copy = await copyNode(tx, node, target, parentId, first ? cmd.name : node.name, now, cmd.op === 'move');
    await appendDriveHistory(tx, copy, eventId);
    copies.set(node.nodeId, copy.nodeId);
    if (first) top = copy;
  }
  if (!top) throw new TransportFailure('CONFLICT');
  return top;
}

function event(eventId: string, operation: NewDriveEvent['operation'], node: DriveNode,
  before: DriveNode | null): NewDriveEvent {
  return { eventId, operation, ...ref(node), revision: node.revision,
    oldParentId: before?.parentId ?? null, oldName: before?.name ?? null,
    newParentId: node.deletedAt ? null : node.parentId, newName: node.deletedAt ? null : node.name };
}

async function transfer(deps: DriveDeps, tx: DriveTx, cmd: Transfer, destinationDigest?: string): Promise<DriveResult> {
  const source = await tx.node(ref(cmd));
  if (!source) throw new TransportFailure('NOT_FOUND');
  const sameCollection = source.collectionId === cmd.to.collectionId;
  const inPlace = cmd.op === 'move' && sameCollection;
  const { name, existing, segments } = await destination(tx, cmd, source, sameCollection);
  const limit = deps.bounds.subtreeNodes;
  // A local move changes only the top binding. The children retain both their IDs and their parent IDs.
  const nodes = inPlace ? [source] : await tx.subtree(ref(source), limit);
  const replaced = existing?.kind === 'folder' && cmd.overwrite
    ? await tx.subtree(ref(existing), limit) : existing ? [existing] : [];
  await deps.hooks.assertDriveLocks(tx, [path(source), ...nodes.map(ref)], cmd.lockToken);
  await deps.hooks.assertDriveLocks(tx, [name, ...replaced.map(ref)], cmd.destinationLockToken);
  assertDriveRevision(source, cmd.expectedRevision);
  checkOverwrite(existing, cmd.overwrite);
  await tx.checkPaths(ref(source), segments);

  const now = new Date(await tx.now()).toISOString();
  const eventId = deps.id();
  if (existing) await tombstone(tx, existing, eventId, now);
  let target: DriveNode;
  if (inPlace) {
    target = { ...source, parentId: cmd.to.parentId, name: cmd.name, revision: source.revision + 1, updatedAt: now };
    await tx.saveNode(target, source.revision);
    await appendDriveHistory(tx, target, eventId);
  } else {
    target = await copyTree(deps, tx, cmd, nodes, eventId, now);
  }
  if (!existing && destinationDigest !== undefined) await tx.bindLock(name, ref(target), destinationDigest);
  await deps.hooks.appendDriveEvent(tx, event(eventId, sameCollection ? cmd.op : 'create', target, inPlace ? source : null));
  if (!sameCollection && cmd.op === 'move') {
    const deletion = deps.id();
    const deleted = await tombstone(tx, source, deletion, now);
    await deps.hooks.appendDriveEvent(tx, event(deletion, 'delete', deleted, source));
  }
  return { ...ref(target), beforeRevision: inPlace ? source.revision : null, revision: target.revision,
    version: target.headVersion, sha256: target.sha256 };
}

export function createDriveMove(deps: DriveDeps): MutationHandler<'move' | 'copy'> {
  return async (actor, spaceId, cmd) => {
    const credential = { ...actor };
    const { lockToken, destinationLockToken, idempotencyKey, ...request } = cmd;
    const destinationDigest = destinationLockToken === undefined ? undefined : await driveTokenDigest(destinationLockToken);
    const intent: DriveIntent = { operation: cmd.op, idempotencyKey, sourceCollectionId: cmd.collectionId,
      destinationCollectionId: cmd.to.collectionId, requestDigest: await driveDigest({ ...request,
        ...(lockToken === undefined ? {} : { lockDigest: await driveTokenDigest(lockToken) }),
        ...(destinationDigest === undefined ? {} : { destinationDigest }) }) };
    const scope = driveScope(deps, credential, spaceId, driveAccess(intent), 'replay');
    return deps.store.transaction(scope, tx => deps.hooks.withDriveMutation(tx, intent,
      () => transfer(deps, tx, cmd, destinationDigest)));
  };
}
