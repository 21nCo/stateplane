import { TransportFailure } from '../errors.js';
import { driveScope, type DriveDeps } from './deps.js';
import { driveText } from './mutation.js';
import type { DriveServices } from './service.js';

export function createDriveFeed(deps: DriveDeps): DriveServices['changes'] {
  return async (credential, spaceId, collectionId, cursor) => {
    const page = { operation: 'changes', collectionId: driveText(collectionId) } as const;
    const scope = driveScope(deps, credential, spaceId, [{ collectionId, capability: 'files:read' }], 'read');
    return deps.store.transaction(scope, async tx => {
      const value = cursor === undefined ? '0' : deps.cursors.open(tx.scope, page, cursor);
      const after = Number(value);
      if (!Number.isSafeInteger(after) || after < 0 || String(after) !== value)
        throw new TransportFailure('CURSOR_INVALID');
      const entries = await tx.feed(collectionId, after, 100);
      const last = entries.at(-1)?.position ?? after;
      return { events: entries.map(entry => entry.event), nextCursor: deps.cursors.seal(tx.scope, page, String(last)) };
    });
  };
}
