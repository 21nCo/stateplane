import type { ActorContext } from '@stateplane/contracts';
export const fixtureActor: ActorContext = { principalId: 'fixture-owner', credentialId: 'fixture-credential' };
export * from './scenarios/all.js';
export * from './conformance.js';
export * from './memory-store.js';
export * from './scenarios/records.js';
export * from './memory-drive.js';
