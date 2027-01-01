import { errorContracts, type StableErrorCode } from '@stateplane/contracts';

export const stableErrorCodes: ReadonlySet<string> = new Set(Object.keys(errorContracts));

/** A transport-detected failure. The override fixes retryability for limits
 * that cannot succeed when repeated unchanged, such as an oversized body. */
export class TransportFailure extends Error {
  constructor(readonly code: string, readonly retryableOverride?: boolean) {
    super(code); this.name = 'TransportFailure';
  }
}

function hostWriteTimeout(error: unknown): boolean {
  return error instanceof Error && (error.name === 'HostProviderTimeoutError' ||
    error.message === 'Query read timeout');
}

/** Map a thrown value to a stable code without reading provider messages.
 * A write that may have committed is never reported as a retryable read. */
export function errorCode(error: unknown, read: boolean): string {
  const name = error instanceof Error ? error.name : '';
  const raw = (error as { code?: unknown })?.code;
  // An agent key may be active although its completion was not observed.
  if (name === 'CommitOutcomeUnknownError' || name === 'AgentKeyOutcomeUnknownError') return 'COMMIT_OUTCOME_UNKNOWN';
  if (typeof raw === 'string' && stableErrorCodes.has(raw)) return raw;
  if (raw === '57014') return read ? 'RATE_LIMITED' : 'COMMIT_OUTCOME_UNKNOWN';
  if (!read && hostWriteTimeout(error)) return 'COMMIT_OUTCOME_UNKNOWN';
  return 'PROVIDER_UNAVAILABLE';
}

/** Repeating a read is safe; an unknown write outcome needs receipt recovery.
 * No override can make a write whose outcome is unknown retryable. */
export function errorRetryable(error: unknown, code: string, read: boolean): boolean {
  if (code === 'COMMIT_OUTCOME_UNKNOWN' && !read) return false;
  let canRetry = code === 'COMMIT_OUTCOME_UNKNOWN' ||
    (Object.hasOwn(errorContracts, code) && errorContracts[code as StableErrorCode].retryable);
  if (error instanceof TransportFailure && error.retryableOverride !== undefined)
    canRetry = error.retryableOverride;
  else if (typeof (error as { retryable?: unknown })?.retryable === 'boolean')
    canRetry = (error as { retryable: boolean }).retryable;
  return canRetry;
}

export function classifyError(error: unknown, read: boolean): { code: string; retryable: boolean } {
  const code = errorCode(error, read);
  return { code, retryable: errorRetryable(error, code, read) };
}
