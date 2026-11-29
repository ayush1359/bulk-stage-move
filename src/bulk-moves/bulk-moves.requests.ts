import { Errors } from '../api/errors';
import { intField, isPlainObject, type Issues, queryInt, rejectUnknown, throwIfIssues } from '../api/validation';
import { OPPORTUNITY_STATUSES, type OpportunityStatus } from '../opportunities/opportunities.repository';
import { type CanonicalValue } from './canonical';
import { type ItemStatus } from './job-progress.repository';

/**
 * Parsing for POST /bulk-moves (Section 4, "Bulk request and validation"). Produces the
 * normalized request: arrays sorted, timestamps as UTC ISO strings, absent filters omitted.
 * That normalized value is what is hashed, stored in bulk_jobs.filters and used to build SQL.
 */

export const IDEMPOTENCY_KEY_MAX = 255;
const ARRAY_MAX = 100;

export interface BulkFilters {
  stage_ids?: number[];
  owner_ids?: number[];
  statuses?: OpportunityStatus[];
  value_min_cents?: number;
  value_max_cents?: number;
  /** Inclusive lower bound, UTC ISO-8601 with milliseconds. */
  created_from?: string;
  /** Exclusive upper bound (half-open range). */
  created_to?: string;
}

export interface BulkMoveRequest {
  destination_stage_id: number;
  filters: BulkFilters;
}

/** The canonical value that is hashed: the destination plus the normalized filters. */
export function canonicalRequest(request: BulkMoveRequest): {
  destination_stage_id: number;
  filters: { [key: string]: CanonicalValue };
} {
  // Absent filters are omitted entirely (never null), so "not given" has one representation.
  const filters = Object.fromEntries<CanonicalValue>(
    Object.entries(request.filters as Record<string, CanonicalValue | undefined>).filter(
      (entry): entry is [string, CanonicalValue] => entry[1] !== undefined,
    ),
  );
  return { destination_stage_id: request.destination_stage_id, filters };
}

/** 400 missing_idempotency_key when absent or empty; 400 validation_failed when too long. */
export function parseIdempotencyKey(raw: string | undefined): string {
  if (raw === undefined || raw === '') throw Errors.missingIdempotencyKey();
  if ([...raw].length > IDEMPOTENCY_KEY_MAX) {
    throw Errors.validation({ 'Idempotency-Key': `must be 1 to ${IDEMPOTENCY_KEY_MAX} characters` });
  }
  return raw;
}

export function parseBulkMoveRequest(input: unknown): BulkMoveRequest {
  if (!isPlainObject(input)) throw Errors.validation({ body: 'must be a JSON object' });
  const issues: Issues = {};
  rejectUnknown(input, ['destination_stage_id', 'filters'], issues);
  const destination_stage_id = intField(input, 'destination_stage_id', 1, issues);

  const filters: BulkFilters = {};
  // Omitted filters and {} mean the same thing: every opportunity in the workspace.
  const raw = input.filters === undefined ? {} : input.filters;
  if (!isPlainObject(raw)) {
    issues.filters = 'must be a JSON object';
  } else {
    const at = (key: string) => `filters.${key}`;
    for (const key of Object.keys(raw)) {
      if (!FILTER_KEYS.includes(key)) issues[at(key)] = 'is not an allowed field';
    }
    const stageIds = idSet(raw, 'stage_ids', issues);
    if (stageIds) filters.stage_ids = stageIds;
    const ownerIds = idSet(raw, 'owner_ids', issues);
    if (ownerIds) filters.owner_ids = ownerIds;
    const statuses = statusSet(raw, issues);
    if (statuses) filters.statuses = statuses;

    const min = optionalInt(raw, 'value_min_cents', issues);
    const max = optionalInt(raw, 'value_max_cents', issues);
    if (min !== undefined) filters.value_min_cents = min;
    if (max !== undefined) filters.value_max_cents = max;
    if (min !== undefined && max !== undefined && min > max) {
      issues[at('value_min_cents')] = 'must not exceed filters.value_max_cents';
    }

    const from = optionalTimestamp(raw, 'created_from', issues);
    const to = optionalTimestamp(raw, 'created_to', issues);
    if (from) filters.created_from = from.toISOString();
    if (to) filters.created_to = to.toISOString();
    if (from && to && from.getTime() >= to.getTime()) {
      issues[at('created_from')] = 'must be before filters.created_to';
    }
  }

  throwIfIssues(issues);
  return { destination_stage_id: destination_stage_id!, filters };
}

const FILTER_KEYS = [
  'stage_ids',
  'owner_ids',
  'statuses',
  'value_min_cents',
  'value_max_cents',
  'created_from',
  'created_to',
];

/** 1–100 unique positive integers, returned sorted. Duplicates are rejected, not dropped. */
function idSet(raw: Record<string, unknown>, key: string, issues: Issues): number[] | undefined {
  const value = raw[key];
  if (value === undefined) return undefined;
  const field = `filters.${key}`;
  if (!Array.isArray(value) || value.length < 1 || value.length > ARRAY_MAX) {
    issues[field] = `must be an array of 1 to ${ARRAY_MAX} positive integers`;
    return undefined;
  }
  if (!value.every((v) => typeof v === 'number' && Number.isSafeInteger(v) && v >= 1)) {
    issues[field] = 'must contain positive integers only';
    return undefined;
  }
  const ids = value as number[];
  if (new Set(ids).size !== ids.length) {
    issues[field] = 'must not contain duplicates';
    return undefined;
  }
  return [...ids].sort((a, b) => a - b);
}

function statusSet(raw: Record<string, unknown>, issues: Issues): OpportunityStatus[] | undefined {
  const value = raw.statuses;
  if (value === undefined) return undefined;
  const field = 'filters.statuses';
  const allowed = OPPORTUNITY_STATUSES as readonly unknown[];
  if (!Array.isArray(value) || value.length < 1 || !value.every((v) => allowed.includes(v))) {
    issues[field] = `must be a non-empty subset of ${OPPORTUNITY_STATUSES.join(', ')}`;
    return undefined;
  }
  if (new Set(value).size !== value.length) {
    issues[field] = 'must not contain duplicates';
    return undefined;
  }
  return [...(value as OpportunityStatus[])].sort();
}

function optionalInt(raw: Record<string, unknown>, key: string, issues: Issues): number | undefined {
  if (raw[key] === undefined) return undefined;
  const sub: Issues = {};
  const value = intField(raw, key, 0, sub);
  if (sub[key]) issues[`filters.${key}`] = sub[key];
  return value;
}

/**
 * ISO-8601 date-time with an explicit offset ("Z" or ±HH:MM) and at most millisecond precision,
 * normalized to UTC. An offset-less local time is ambiguous and is rejected; so are sub-millisecond
 * digits, which a millisecond clock would silently truncate.
 */
const ISO_TIMESTAMP =
  /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,3}))?(?:(Z)|([+-])(\d{2}):(\d{2}))$/;

export function parseTimestamp(text: string): Date | undefined {
  const m = ISO_TIMESTAMP.exec(text);
  if (!m) return undefined;
  const [, y, mo, d, h, mi, s, frac, z, sign, oh, om] = m;
  const n = (v: string | undefined) => Number(v ?? '0');
  if (n(y) < 1 || n(mo) < 1 || n(mo) > 12 || n(h) > 23 || n(mi) > 59 || n(s) > 59) return undefined;
  if (!z && (n(oh) > 23 || n(om) > 59)) return undefined;
  const date = new Date(0);
  date.setUTCFullYear(n(y), n(mo) - 1, n(d));
  date.setUTCHours(n(h), n(mi), n(s), n((frac ?? '').padEnd(3, '0')));
  // Reject calendar overflow such as 2025-02-30 (which Date would roll into March).
  if (date.getUTCFullYear() !== n(y) || date.getUTCMonth() !== n(mo) - 1 || date.getUTCDate() !== n(d)) {
    return undefined;
  }
  const offsetMs = z ? 0 : (sign === '-' ? -1 : 1) * (n(oh) * 60 + n(om)) * 60_000;
  return new Date(date.getTime() - offsetMs);
}

function optionalTimestamp(raw: Record<string, unknown>, key: string, issues: Issues): Date | undefined {
  const value = raw[key];
  if (value === undefined) return undefined;
  const parsed = typeof value === 'string' ? parseTimestamp(value) : undefined;
  if (!parsed) {
    issues[`filters.${key}`] =
      'must be an ISO-8601 date-time with an offset, e.g. 2025-06-01T00:00:00Z (at most millisecond precision)';
  }
  return parsed;
}

/** GET /bulk-moves/:job_id/items: ?limit is 1–500 (Section 4); the default is ours. */
export const ITEMS_PAGE_LIMIT = { default: 100, min: 1, max: 500 } as const;
const ITEM_STATUSES: readonly ItemStatus[] = ['pending', 'moved', 'skipped', 'failed'];

export function parseItemsQuery(query: Record<string, unknown>): {
  limit: number;
  afterSeq: number;
  status: ItemStatus | null;
} {
  const issues: Issues = {};
  rejectUnknown(query, ['limit', 'after_seq', 'status'], issues);
  const limit = queryInt(query, 'limit', ITEMS_PAGE_LIMIT, issues) ?? ITEMS_PAGE_LIMIT.default;
  const afterSeq = queryInt(query, 'after_seq', { min: 1, max: Number.MAX_SAFE_INTEGER }, issues) ?? 0;
  let status: ItemStatus | null = null;
  const raw = query.status;
  if (raw !== undefined) {
    const match = ITEM_STATUSES.find((s) => s === raw);
    if (match) status = match;
    else issues.status = `must be one of ${ITEM_STATUSES.join(', ')}`;
  }
  throwIfIssues(issues);
  return { limit, afterSeq, status };
}
