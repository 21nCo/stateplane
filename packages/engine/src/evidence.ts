import { invalid } from './errors.js';
import { hasOwn, isArray, ownDescriptor, ownKeys, prototypeOf, utf8Bytes, NativeDate } from './intrinsics.js';
import { includes, scalarString, type ProxyDetector } from './schema.js';

export const at = <T>(list: readonly T[], index: number): T => ownDescriptor(list, index)!.value as T;
export const iso = (value: unknown) => value == null ? null : new NativeDate(value as string).toISOString();
export function boundedText(value: unknown, bytes: number): value is string {
  return typeof value === 'string' && value.length > 0 && value.length <= bytes && scalarString(value) && utf8Bytes(value) <= bytes;
}
export const reference = (value: unknown): value is string => boundedText(value, 256);

/** Inspect a parsed request or an in-process snapshot guarded by the host's detector. */
export function fields(value: unknown, allowed: readonly string[], required: readonly string[], detectProxy?: ProxyDetector) {
  if (!value || typeof value !== 'object' || detectProxy?.(value) || isArray(value)) invalid();
  const prototype = prototypeOf(value);
  if (prototype !== null && prototype !== Object.prototype) invalid();
  const result: Record<string, unknown> = Object.create(null);
  const keys = ownKeys(value);
  for (let i = 0; i < keys.length; i++) {
    const name = keys[i], slot = ownDescriptor(value, name);
    if (typeof name !== 'string' || !includes(allowed, name) || !slot?.enumerable ||
      !hasOwn(slot, 'value') || slot.value === undefined) invalid();
    result[name] = slot.value;
  }
  for (let i = 0; i < required.length; i++) if (!hasOwn(result, required[i])) invalid();
  return result;
}
