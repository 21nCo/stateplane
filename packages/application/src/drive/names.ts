import { driveBounds, normalizeKeyText } from '@stateplane/contracts';
import { TransportFailure } from '../errors.js';
import { measureText } from '../extraction.js';

const descriptor = Object.getOwnPropertyDescriptor;
const define = Object.defineProperty;
const own = Object.hasOwn;
const isArray = Array.isArray;
const includes = String.prototype.includes;
const apply = Reflect.apply;
function invalid(): never { throw new TransportFailure('INVALID_ARGUMENT'); }

/** Accept a decoded segment once. The stored display name and the case-sensitive sibling key are identical. */
export function driveName(input: unknown): string {
  if (typeof input !== 'string' || !measureText(input)) invalid();
  const name = normalizeKeyText(input);
  if (!name || name === '.' || name === '..' || apply(includes, name, ['/']) ||
    measureText(name)!.bytes > driveBounds.nameBytes) invalid();
  return name;
}

/**
 * Validate a parsed, decoded segment array. [] is the space root. Count the
 * named root and every intervening slash, with no leading slash. A caller
 * resolving relative paths must check the complete resulting path too.
 */
export function drivePath(segments: readonly string[]): string[] {
  if (!isArray(segments) || segments.length > driveBounds.depth) invalid();
  const path: string[] = [];
  let bytes = 0;
  for (let i = 0; i < segments.length; i++) {
    const slot = descriptor(segments, i);
    if (!slot?.enumerable || !own(slot, 'value')) invalid();
    const name = driveName(slot.value);
    bytes += (i ? 1 : 0) + measureText(name)!.bytes;
    if (bytes > driveBounds.pathBytes) invalid();
    define(path, i, { value: name, enumerable: true, writable: true, configurable: true });
  }
  return path;
}
