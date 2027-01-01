import type { StableErrorCode } from '@stateplane/contracts';
import type { EngineFailure } from './types.js';

export class EngineError extends Error implements EngineFailure {
  constructor(readonly code: StableErrorCode, message: string = code, readonly currentRevision?: number) {
    super(message);
    this.name = 'EngineError';
  }
}

export function invalid(message?: string): never { throw new EngineError('INVALID_ARGUMENT', message); }
