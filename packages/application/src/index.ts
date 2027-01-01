import type { ActorContext, Capability, CollectionId, SpaceId } from '@stateplane/contracts';
export interface Authorizer { require(actor: ActorContext, spaceId: SpaceId, collectionId: CollectionId, capability: Capability): Promise<void>; }
export interface UnitOfWork { transaction<T>(operation: () => Promise<T>): Promise<T>; }
export interface ApplicationPorts { authorizer: Authorizer; unitOfWork: UnitOfWork; }
/** Bind the scaffold application to its supplied service ports. */
export function createApplication(ports: ApplicationPorts): ApplicationPorts { return ports; }
export * from './routing.js';
export * from './errors.js';
export * from './analysis.js';
export type { SourceContent, StateplaneServices } from './services.js';
export * from './blobs.js';
export * from './extraction.js';
export type {
  AnalysisServices, ByteRange, CliMountOptions, HostIdentity, HostServices, HttpMountOptions, Job, JobPort, LedgerServices,
  RateClass, RequestContext, RequestLimits, RequestObservation
} from './host.js';
export type { BlobBody as RangedBlobBody, BlobStore as RangedBlobStore } from './host.js';
export * from './drive/types.js';
export * from './drive/port.js';
export * from './drive/service.js';
export * from './drive/names.js';
export * from './drive/deps.js';
export * from './drive/mutation.js';
export * from './drive/services.js';
export { createManifestWriter } from './drive/manifest.js';
