import { EngineError, invalid } from './errors.js';
import { at, boundedText, fields, iso, reference } from './evidence.js';
import { append as put, isFiniteNumber, NativeDate } from './intrinsics.js';
import { fingerprint, utcInstant, type ProxyDetector } from './schema.js';

export type ClaimReviewStatus = 'unreviewed' | 'accepted' | 'rejected';
/** A cited source, optionally a half-open code-point range of one of its extraction versions. */
export interface ClaimEvidenceView {
  collectionId: string; sourceId: string; extractionVersion: number | null; start: number | null; end: number | null;
}
export interface ClaimView {
  claimId: string; collectionId: string; revision: number; latestRevision: number; previousRevision: number | null;
  statement: string; attributedTo: string; observedAt: string | null; validFrom: string | null; validUntil: string | null;
  review: { status: ClaimReviewStatus; reviewedBy: string | null; reviewedAt: string | null };
  evidence: ClaimEvidenceView[]; createdBy: string; recordedBy: string | null; createdAt: string; committedAt: string;
  replayed: boolean;
}
export const claimBounds = Object.freeze({ statementBytes: 1_048_576, attributionBytes: 1_024, evidence: 32, page: 25 });

const isSafeInteger = Number.isSafeInteger;
const parseTime = NativeDate.parse;
const contentFields = ['statement', 'attributedTo', 'observedAt', 'validFrom', 'validUntil', 'evidence',
  'idempotencyKey', 'baseRevision'];
const stringify = JSON.stringify;
export const reviewStatuses: readonly string[] = Object.freeze(['unreviewed', 'accepted', 'rejected']);
const sourceFields = Object.freeze(['collectionId', 'sourceId']);
const evidenceFields = Object.freeze(['collectionId', 'sourceId', 'extractionVersion', 'start', 'end']);
export interface Content {
  statement: string; attributedTo: string; observedAt: string | null; validFrom: string | null; validUntil: string | null;
  evidence: ClaimEvidenceView[];
}
export const derivedClaimId = async (credentialId: string, key: string) => `clm_${await fingerprint(['claim', credentialId, key])}`;
/**
 * A UTC instant of at most millisecond precision, which views report
 * exactly. `utcInstant` drops trailing zeros, so a normalized instant has
 * at most three fraction digits when it is at most 24 characters long.
 */
export function optionalInstant(value: unknown, name: string): string | null {
  if (value === undefined) return null;
  if (typeof value !== 'string') invalid(`Invalid ${name}`);
  let instant: string;
  try { instant = utcInstant(value); } catch { return invalid(`Invalid ${name}`); }
  if (instant.length > 24) invalid(`${name} has more than millisecond precision`);
  if (instant[17] === '6') invalid(`${name} is a leap second, which claim times cannot represent`);
  return instant;
}
export const positive = (value: unknown): value is number => isSafeInteger(value) && (value as number) >= 1;

/** One evidence item; ranges are code points of the cited extraction version's content. */
export function evidenceItem(value: unknown, detectProxy?: ProxyDetector): ClaimEvidenceView {
  const item = fields(value, evidenceFields, sourceFields, detectProxy);
  if (!reference(item.collectionId) || !reference(item.sourceId)) invalid('Invalid evidence source');
  const version = item.extractionVersion === undefined ? null : item.extractionVersion;
  if (version !== null && !positive(version)) invalid('Evidence extractionVersion must be a positive integer');
  if ((item.start === undefined) !== (item.end === undefined)) invalid('Evidence start and end go together');
  let start: number | null = null;
  let end: number | null = null;
  if (item.start !== undefined) {
    if (version === null) invalid('An evidence range needs an extractionVersion');
    if (!isSafeInteger(item.start) || !isSafeInteger(item.end) || (item.start as number) < 0 ||
      (item.start as number) >= (item.end as number)) invalid('Evidence range must be a nonempty half-open range');
    start = item.start as number;
    end = item.end as number;
  }
  return { collectionId: item.collectionId, sourceId: item.sourceId, extractionVersion: version, start, end };
}
/** A plain array of evidence items, read by own index. */
export function evidenceList(value: unknown, detectProxy?: ProxyDetector): ClaimEvidenceView[] {
  const evidence: ClaimEvidenceView[] = [];
  if (value === undefined) return evidence;
  if (!value || typeof value !== 'object' || detectProxy?.(value) || !Array.isArray(value) ||
    Object.getPrototypeOf(value) !== Array.prototype) invalid('evidence must be an array');
  const length = Object.getOwnPropertyDescriptor(value, 'length')!.value as number;
  if (length > claimBounds.evidence) invalid('Too many evidence items');
  // Every index is checked below, so exactly `length` indices plus `length` admits no other member.
  if (Reflect.ownKeys(value).length !== length + 1) invalid('evidence must be a plain array');
  for (let i = 0; i < length; i++) {
    const item = Object.getOwnPropertyDescriptor(value, i);
    if (!item?.enumerable || !Object.hasOwn(item, 'value')) invalid('evidence must be a plain array');
    put(evidence, evidenceItem(item.value, detectProxy));
  }
  return evidence;
}
/** Validate a claim's content after its transaction has authorized the caller. */
export function claimContent(value: Record<string, unknown>, detectProxy?: ProxyDetector): Content {
  const input = fields(value, contentFields, ['statement', 'attributedTo'], detectProxy);
  if (!boundedText(input.statement, claimBounds.statementBytes)) invalid('Invalid statement');
  if (!boundedText(input.attributedTo, claimBounds.attributionBytes)) invalid('Invalid attributedTo');
  return { statement: input.statement, attributedTo: input.attributedTo,
    observedAt: optionalInstant(input.observedAt, 'observedAt'), validFrom: optionalInstant(input.validFrom, 'validFrom'),
    validUntil: optionalInstant(input.validUntil, 'validUntil'), evidence: evidenceList(input.evidence, detectProxy) };
}
/** Evidence as JSON rows `[collection, source, version, start, end]`, built from checked values only. */
export function evidenceJson(evidence: readonly ClaimEvidenceView[]): string {
  let text = '[';
  for (let i = 0; i < evidence.length; i++) {
    const { collectionId, sourceId, extractionVersion, start, end } = at(evidence, i);
    const number = (value: number | null) => value === null ? 'null' : `${value}`;
    text += `${i ? ',' : ''}[${stringify(collectionId)},${stringify(sourceId)},${number(extractionVersion)},${number(start)},${number(end)}]`;
  }
  return `${text}]`;
}
export const nullable = (value: unknown) => value === null ? null : Number(value);
export function claimView(row: Record<string, unknown>, replayed: boolean): ClaimView {
  const stored = row.evidence as unknown[][];
  const evidence: ClaimEvidenceView[] = [];
  for (let i = 0; i < stored.length; i++) {
    const item = stored[i];
    put(evidence, { collectionId: String(item[0]), sourceId: String(item[1]), extractionVersion: nullable(item[2]),
      start: nullable(item[3]), end: nullable(item[4]) });
  }
  return { claimId: String(row.claim_id), collectionId: String(row.collection_id), revision: Number(row.revision),
    latestRevision: Number(row.latest), previousRevision: nullable(row.previous_revision), statement: String(row.statement),
    attributedTo: String(row.attributed_to), observedAt: iso(row.observed_at), validFrom: iso(row.valid_from),
    validUntil: iso(row.valid_until), review: { status: row.review_status as ClaimReviewStatus,
      reviewedBy: row.reviewed_by as string | null, reviewedAt: iso(row.reviewed_at) },
    evidence, createdBy: String(row.principal_id), recordedBy: row.recorded_by === null ? null : String(row.recorded_by),
    createdAt: iso(row.created_at)!, committedAt: iso(row.committed_at)!, replayed };
}

/** The adapter supplies the authority clock and already authorized source metadata. */
export function checkContent(content: Content, now: number, sources: readonly { live: boolean; length: number | null }[]): void {
  if (!isFiniteNumber(now) || (content.observedAt && parseTime(content.observedAt) > now)) invalid('Invalid observation time');
  if (content.validFrom && content.validUntil && parseTime(content.validFrom) > parseTime(content.validUntil))
    invalid('validFrom is after validUntil');
  for (let i = 0; i < content.evidence.length; i++) {
    const citation = at(content.evidence, i), source = sources[i];
    if (!source?.live || (citation.extractionVersion !== null && (!isSafeInteger(source.length) || source.length === null || source.length < 0))) throw new EngineError('NOT_FOUND');
    if (citation.end !== null && (source.length === null || citation.end > source.length)) invalid('Invalid evidence range');
  }
}

/** Match retries only after authorizing the whole history and comparing the stored actor and content. */
export function claimTransition(operation: 'review' | 'revise' | 'delete', base: number, latest: number,
  deleted: boolean, sameSuccessor = false, status?: ClaimReviewStatus) {
  if (!positive(base) || !positive(latest) || (operation === 'review' && status !== 'accepted' && status !== 'rejected')) invalid();
  if (deleted && operation === 'delete' && base === latest) return { revision: latest, replayed: true };
  if (deleted || base > latest) throw new EngineError('NOT_FOUND');
  if (base < latest && (operation === 'delete' || !sameSuccessor))
    throw new EngineError('REVISION_CONFLICT', 'A later claim revision exists', latest);
  if (operation === 'delete') return { revision: latest, replayed: false };
  if (!positive(base + 1)) throw new EngineError('CONFLICT');
  return { revision: base + 1, replayed: base < latest, status: operation === 'review' ? status : 'unreviewed' };
}

/** Compare an authorized revision with its original credential, including citation order and millisecond times. */
export function sameRevision(stored: ClaimView, storedCredentialId: string, actor: { credentialId: string; principalId: string },
  content: Content, status: ClaimReviewStatus = 'unreviewed'): boolean {
  const equalTime = (a: string | null, b: string | null) => a === b || (a !== null && b !== null && parseTime(a) === parseTime(b));
  return storedCredentialId === actor.credentialId && stored.recordedBy === actor.principalId && stored.review.status === status &&
    stored.statement === content.statement && stored.attributedTo === content.attributedTo &&
    equalTime(stored.observedAt, content.observedAt) && equalTime(stored.validFrom, content.validFrom) &&
    equalTime(stored.validUntil, content.validUntil) && evidenceJson(stored.evidence) === evidenceJson(content.evidence);
}

export function sameReview(base: ClaimView, successor: ClaimView, storedCredentialId: string,
  actor: { credentialId: string; principalId: string }, status: 'accepted' | 'rejected'): boolean {
  return successor.claimId === base.claimId && successor.collectionId === base.collectionId &&
    successor.revision === base.revision + 1 && successor.previousRevision === base.revision &&
    sameRevision(successor, storedCredentialId, actor, base, status);
}
