/**
 * Failure classification for the chunk transaction (Section 6). This is the only place that maps
 * an error to a recovery policy, so the whole policy can be read in one table:
 *
 *   SQLSTATE / condition                          action
 *   40P01 deadlock, 40001 serialization            retry_transaction (2 in-process retries, then retry_job)
 *   55P03 lock timeout, 57014 statement timeout    retry_job_smaller (job-level retry, next slice half size)
 *   08xxx connection, 57P01 admin shutdown,
 *     53300 too many connections, socket errors    retry_job
 *   class 23 raised by one row in step (c) or (d)  row_mode (re-run the chunk with a savepoint per item)
 *   23503 on the destination stage's FK            fail_job (job-fatal)
 *   anything else                                  retry_job (transient by default, counts toward MAX_ATTEMPTS)
 *
 * Two outcomes are not errors and never reach this table: a fence that matches 0 rows (the lease
 * is gone: stop silently) and a CAS mismatch (the deal changed: the item is skipped).
 */

export type FailureAction = 'retry_transaction' | 'retry_job_smaller' | 'retry_job' | 'row_mode' | 'fail_job';

/** What kind of failure it was, for logs and last_error; `action` is what the worker does. */
export type FailureCategory =
  | 'transaction_conflict'
  | 'contention'
  | 'infrastructure'
  | 'row_constraint'
  | 'invalid_destination'
  | 'unknown';

export interface Failure {
  action: FailureAction;
  category: FailureCategory;
  /** The SQLSTATE (or Node socket error code) when there is one; recorded in last_error. */
  code: string | null;
  constraint: string | null;
}

/** The chunk steps whose class 23 errors can be attributed to a single item (Section 6). */
export type RowStep = 'cas' | 'transitions';

/**
 * A class 23 (integrity constraint) error raised while step (c) or (d) wrote specific items. Only
 * errors wrapped in this class are eligible for row mode; a class 23 error anywhere else in the
 * chunk cannot be attributed to an item and takes the job-level path. `code` and `constraint`
 * are copied from the PostgreSQL error so callers can still match on them.
 */
export class RowConstraintError extends Error {
  readonly code: string;
  readonly constraint: string | null;

  constructor(
    readonly step: RowStep,
    cause: Error,
  ) {
    super(cause.message, { cause });
    this.name = 'RowConstraintError';
    this.code = errorCode(cause) ?? '23000';
    this.constraint = constraintOf(cause);
  }
}

/**
 * The foreign keys that check the destination stage: step (c) writes it into opportunities.stage_id
 * and step (d) into stage_transitions.to_stage_id. Any other FK failure is a row error.
 */
const DESTINATION_STAGE_FKS: Record<RowStep, string> = {
  cas: 'opportunities_workspace_id_stage_id_fkey',
  transitions: 'stage_transitions_workspace_id_to_stage_id_fkey',
};

const TRANSACTION_CONFLICTS = new Set(['40P01', '40001']);
const TIMEOUTS = new Set(['55P03', '57014']);
const INFRASTRUCTURE = new Set(['57P01', '53300']);
/** Node socket errors: the connection to PostgreSQL failed without a SQLSTATE. */
const SOCKET_ERRORS = new Set(['ECONNREFUSED', 'ECONNRESET', 'EPIPE', 'ETIMEDOUT', 'EHOSTUNREACH']);

export const TIMEOUT_CODES: ReadonlySet<string> = TIMEOUTS;

export function classifyFailure(err: unknown): Failure {
  const code = errorCode(err);
  const constraint = constraintOf(err);
  const failure = (action: FailureAction, category: FailureCategory): Failure => ({ action, category, code, constraint });

  if (err instanceof RowConstraintError) {
    const destinationInvalid = err.code === '23503' && err.constraint === DESTINATION_STAGE_FKS[err.step];
    return destinationInvalid ? failure('fail_job', 'invalid_destination') : failure('row_mode', 'row_constraint');
  }
  if (code !== null && TRANSACTION_CONFLICTS.has(code)) return failure('retry_transaction', 'transaction_conflict');
  if (code !== null && TIMEOUTS.has(code)) return failure('retry_job_smaller', 'contention');
  if (code !== null && (code.startsWith('08') || INFRASTRUCTURE.has(code) || SOCKET_ERRORS.has(code))) {
    return failure('retry_job', 'infrastructure');
  }
  return failure('retry_job', 'unknown');
}

/** Whether `err` is a class 23 PostgreSQL error (integrity constraint violation). */
export function isIntegrityViolation(err: unknown): err is Error {
  return err instanceof Error && (errorCode(err)?.startsWith('23') ?? false);
}

function errorCode(err: unknown): string | null {
  const code = err instanceof Error ? (err as { code?: unknown }).code : undefined;
  return typeof code === 'string' ? code : null;
}

function constraintOf(err: unknown): string | null {
  const constraint = err instanceof Error ? (err as { constraint?: unknown }).constraint : undefined;
  return typeof constraint === 'string' ? constraint : null;
}
