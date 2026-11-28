import {
  intField,
  isPlainObject,
  type Issues,
  queryInt,
  rejectUnknown,
  textField,
  throwIfIssues,
} from '../api/validation';
import { Errors } from '../api/errors';
import { type NewOpportunity, OPPORTUNITY_STATUSES, type OpportunityStatus } from './opportunities.repository';

/** Request parsing for the Part 1 endpoints (Section 4). Limits mirror the schema's CHECKs. */

const NAME_MAX = 200;
export const PAGE_LIMIT = { default: 50, min: 1, max: 200 } as const;

function body(input: unknown): Record<string, unknown> {
  if (!isPlainObject(input)) throw Errors.validation({ body: 'must be a JSON object' });
  return input;
}

export function parseCreateOpportunity(input: unknown): NewOpportunity {
  const b = body(input);
  const issues: Issues = {};
  rejectUnknown(b, ['name', 'stage_id', 'owner_id', 'value_cents', 'status'], issues);
  const name = textField(b, 'name', NAME_MAX, issues);
  const stage_id = intField(b, 'stage_id', 1, issues);
  const owner_id = intField(b, 'owner_id', 1, issues);
  const value_cents = intField(b, 'value_cents', 0, issues);
  let status: OpportunityStatus = 'open';
  if (b.status !== undefined) {
    if (OPPORTUNITY_STATUSES.includes(b.status as OpportunityStatus)) {
      status = b.status as OpportunityStatus;
    } else {
      issues.status = `must be one of ${OPPORTUNITY_STATUSES.join(', ')}`;
    }
  }
  throwIfIssues(issues);
  // throwIfIssues guarantees every required field was parsed.
  return { name: name!, stage_id: stage_id!, owner_id: owner_id!, value_cents: value_cents!, status };
}

export function parseMoveOpportunity(input: unknown): { to_stage_id: number } {
  const b = body(input);
  const issues: Issues = {};
  rejectUnknown(b, ['to_stage_id'], issues);
  const to_stage_id = intField(b, 'to_stage_id', 1, issues);
  throwIfIssues(issues);
  return { to_stage_id: to_stage_id! };
}

export function parseStagePageQuery(query: Record<string, unknown>): { limit: number; afterId: number } {
  const issues: Issues = {};
  rejectUnknown(query, ['limit', 'after_id'], issues);
  const limit = queryInt(query, 'limit', PAGE_LIMIT, issues) ?? PAGE_LIMIT.default;
  const afterId = queryInt(query, 'after_id', { min: 1, max: Number.MAX_SAFE_INTEGER }, issues) ?? 0;
  throwIfIssues(issues);
  return { limit, afterId };
}
