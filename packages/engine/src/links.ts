import type { Capability } from '@stateplane/contracts';
import { EngineError, invalid } from './errors.js';
import { at, boundedText, fields, iso, reference } from './evidence.js';
import { append } from './intrinsics.js';
import { fingerprint, type ProxyDetector } from './schema.js';
import type { CollectionRef, EndpointRef, LinkDefinition, LinkState } from './types.js';

export type LinkEndpointKind = 'record' | 'source' | 'claim';
export interface LinkEndpoint { kind: LinkEndpointKind; collectionId: string; id: string }
export type LinkPolicy = 'restrict' | 'detach';
export interface LinkView {
  linkId: string; collectionId: string; type: string; policy: LinkPolicy; from: LinkEndpoint; to: LinkEndpoint;
  revision: number; deleted: boolean; createdAt: string; deletedAt: string | null; replayed: boolean;
}
export const linkBounds = Object.freeze({ typeBytes: 256, page: 50 });
const endpointFields = Object.freeze(['kind', 'collectionId', 'id']);
export const readCapabilities: readonly Capability[] = Object.freeze(['records:read', 'sources:read', 'claims:read']);

export const readOf = (kind: LinkEndpointKind): Capability =>
  kind === 'record' ? 'records:read' : kind === 'source' ? 'sources:read' : 'claims:read';
export const writeOf = (kind: LinkEndpointKind): Capability =>
  kind === 'record' ? 'records:write' : kind === 'source' ? 'sources:write' : 'claims:write';
export const derivedLinkId = async (credentialId: string, key: string) => `lnk_${await fingerprint(['link', credentialId, key])}`;
export const sameEndpoint = (a: LinkEndpoint, b: LinkEndpoint) => a.kind === b.kind && a.collectionId === b.collectionId && a.id === b.id;
export function endpointKind(value: unknown): LinkEndpointKind {
  if (value !== 'record' && value !== 'source' && value !== 'claim') invalid('Endpoint kind must be record, source or claim');
  return value;
}
export function endpoint(value: unknown, detectProxy?: ProxyDetector): LinkEndpoint {
  const input = fields(value, endpointFields, endpointFields, detectProxy);
  const kind = endpointKind(input.kind);
  if (!reference(input.collectionId) || !reference(input.id)) invalid('Invalid link endpoint');
  return { kind, collectionId: input.collectionId, id: input.id };
}
export function linkView(row: Record<string, unknown>, replayed: boolean): LinkView {
  return { linkId: String(row.link_id), collectionId: String(row.collection_id), type: String(row.link_type),
    policy: row.deletion_policy as LinkPolicy,
    from: { kind: row.from_kind as LinkEndpointKind, collectionId: String(row.from_collection_id), id: String(row.from_id) },
    to: { kind: row.to_kind as LinkEndpointKind, collectionId: String(row.to_collection_id), id: String(row.to_id) },
    revision: Number(row.revision), deleted: row.tombstone === true, createdAt: iso(row.created_at)!,
    deletedAt: iso(row.tombstoned_at), replayed };
}
/** A stored link's endpoints, read by own index (`at`), never through an array iterator. */
export const endpointsOf = (row: Record<string, unknown>): readonly LinkEndpoint[] => {
  const view = linkView(row, false);
  return [view.from, view.to];
};

export function validateLink(owner: CollectionRef, link: LinkDefinition): void {
  const { from, to, policy, type } = link;
  if (!boundedText(type, linkBounds.typeBytes) || (policy !== 'restrict' && policy !== 'detach')) invalid();
  for (let i = 0; i < 2; i++) {
    const side = i ? to : from;
    if (!side || !reference(side.id) || !reference(side.collectionId)) invalid();
    endpointKind(side.kind);
    if (side.spaceId !== owner.spaceId) throw new EngineError('FORBIDDEN');
  }
  if (sameEndpoint(from, to) || (owner.collectionId !== from.collectionId && owner.collectionId !== to.collectionId)) invalid();
}

export function fenced(collectionId: string, capability: Capability, collections: readonly string[], wanted: readonly Capability[]) {
  for (let i = 0; i < collections.length; i++)
    if (at(collections, i) === collectionId && at(wanted, i) === capability) return true;
  return false;
}

export function endpointVisible(side: LinkEndpoint, cited: readonly string[],
  has: (collectionId: string, capability: Capability) => boolean): boolean {
  if (!has(side.collectionId, readOf(side.kind))) return false;
  for (let i = 0; i < cited.length; i++) if (!has(at(cited, i), 'sources:read')) return false;
  return true;
}

/** Inspect every incident edge before exposing any detach decision. */
export function incidentDetaches(target: EndpointRef, links: readonly LinkState[]): LinkState[] {
  const detach: LinkState[] = [];
  for (let i = 0; i < links.length; i++) {
    const link = at(links, i);
    if (link.deleted || link.spaceId !== target.spaceId ||
      (!sameEndpoint(link.from, target) && !sameEndpoint(link.to, target))) continue;
    if (link.policy !== 'detach') throw new EngineError('LINK_RESTRICTED');
    append(detach, link);
  }
  return detach;
}

/** Compare only after both the requested and original endpoint grants have been fenced. */
export function checkLinkReplay(stored: LinkState, requested: CollectionRef & LinkDefinition): void {
  if (stored.spaceId !== requested.spaceId || stored.collectionId !== requested.collectionId ||
    stored.type !== requested.type || stored.policy !== requested.policy ||
    stored.from.spaceId !== requested.from.spaceId || stored.to.spaceId !== requested.to.spaceId ||
    !sameEndpoint(stored.from, requested.from) || !sameEndpoint(stored.to, requested.to))
    throw new EngineError('IDEMPOTENCY_MISMATCH');
}
