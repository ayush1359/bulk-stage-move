import { Errors } from './errors';

/**
 * Request validation primitives. Rules mirror the schema's CHECKs so the database never sees a
 * value it would reject, and every problem in a request is reported at once (400
 * validation_failed, details.fields). JSON numbers must be safe integers: "42" is not 42.
 */

export type Issues = Record<string, string>;

const POSITIVE_INT = /^[1-9][0-9]*$/;

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

/** Reports every key not in `allowed`. Unknown input is rejected, never silently ignored. */
export function rejectUnknown(input: Record<string, unknown>, allowed: readonly string[], issues: Issues): void {
  for (const key of Object.keys(input)) {
    if (!allowed.includes(key)) issues[key] = 'is not an allowed field';
  }
}

export function intField(
  input: Record<string, unknown>,
  key: string,
  min: number,
  issues: Issues,
): number | undefined {
  const value = input[key];
  if (value === undefined) {
    issues[key] = 'is required';
  } else if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < min) {
    issues[key] = min === 0 ? 'must be a non-negative integer' : 'must be a positive integer';
  } else {
    return value;
  }
  return undefined;
}

/** Length is counted in characters (code points), as PostgreSQL's length() does. */
export function textField(
  input: Record<string, unknown>,
  key: string,
  maxLength: number,
  issues: Issues,
): string | undefined {
  const value = input[key];
  if (value === undefined) {
    issues[key] = 'is required';
  } else if (typeof value !== 'string') {
    issues[key] = 'must be a string';
  } else if (value.includes('\u0000')) {
    issues[key] = 'must not contain NUL characters'; // PostgreSQL text cannot store them
  } else {
    const length = [...value].length;
    if (length < 1 || length > maxLength) {
      issues[key] = `must be between 1 and ${maxLength} characters`;
    } else {
      return value;
    }
  }
  return undefined;
}

/** A path segment that identifies a row: a positive integer within the safe range. */
export function parsePathId(value: string, name: string): number {
  const id = parseDigits(value);
  if (id === undefined || id < 1) throw Errors.validation({ [name]: 'must be a positive integer' });
  return id;
}

/** Parses an optional query-string integer; repeated or non-decimal values are rejected. */
export function queryInt(
  query: Record<string, unknown>,
  key: string,
  bounds: { min: number; max: number },
  issues: Issues,
): number | undefined {
  const raw = query[key];
  if (raw === undefined) return undefined;
  const value = typeof raw === 'string' ? parseDigits(raw) : undefined;
  if (value === undefined || value < bounds.min || value > bounds.max) {
    issues[key] =
      bounds.max === Number.MAX_SAFE_INTEGER
        ? `must be an integer of at least ${bounds.min}`
        : `must be an integer between ${bounds.min} and ${bounds.max}`;
    return undefined;
  }
  return value;
}

export function throwIfIssues(issues: Issues): void {
  if (Object.keys(issues).length > 0) throw Errors.validation(issues);
}

function parseDigits(value: string): number | undefined {
  if (value === '0') return 0;
  if (!POSITIVE_INT.test(value)) return undefined;
  const n = Number(value);
  return Number.isSafeInteger(n) ? n : undefined;
}

/** The X-Workspace-Id rule: one positive integer. Absent, repeated or malformed is invalid. */
export function parseWorkspaceHeader(raw: string | string[] | undefined): number | undefined {
  if (typeof raw !== 'string') return undefined;
  const id = parseDigits(raw);
  return id !== undefined && id >= 1 ? id : undefined;
}
