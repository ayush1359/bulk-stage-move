import { classifyFailure, RowConstraintError } from '../src/worker/failures';
import {
  isExhausted,
  jobRetryDelayMs,
  MAX_ATTEMPTS,
  MIN_CHUNK_SIZE,
  sliceChunkSize,
  TRANSACTION_RETRIES,
  transactionRetryDelayMs,
} from '../src/worker/retry-policy';

/** An error shaped like the ones node-postgres raises: a message plus SQLSTATE fields. */
function pgError(code: string, constraint?: string): Error {
  return Object.assign(new Error(`pg ${code}`), { code, ...(constraint ? { constraint } : {}) });
}

/**
 * The policy as data (src/worker/failures.ts). The PostgreSQL behaviour behind each row is proven against a real
 * database in worker-recovery.spec.ts; these tests pin the table and the arithmetic exactly.
 */
describe('failure classification', () => {
  it.each([
    ['40P01', 'retry_transaction', 'transaction_conflict'],
    ['40001', 'retry_transaction', 'transaction_conflict'],
    ['55P03', 'retry_job_smaller', 'contention'],
    ['57014', 'retry_job_smaller', 'contention'],
    ['08006', 'retry_job', 'infrastructure'],
    ['08000', 'retry_job', 'infrastructure'],
    ['57P01', 'retry_job', 'infrastructure'],
    ['53300', 'retry_job', 'infrastructure'],
    ['ECONNRESET', 'retry_job', 'infrastructure'],
    ['P0001', 'retry_job', 'unknown'],
    ['42P01', 'retry_job', 'unknown'],
  ])('%s → %s (%s)', (code, action, category) => {
    expect(classifyFailure(pgError(code))).toMatchObject({ action, category, code });
  });

  it('an error without a SQLSTATE is unknown, so transient', () => {
    expect(classifyFailure(new Error('Connection terminated unexpectedly'))).toEqual({
      action: 'retry_job',
      category: 'unknown',
      code: null,
      constraint: null,
    });
    expect(classifyFailure('not even an Error')).toMatchObject({ action: 'retry_job', code: null });
  });

  it('class 23 is a row error only when step (c) or (d) raised it; anywhere else it is not attributable', () => {
    expect(classifyFailure(new RowConstraintError('cas', pgError('23514', 'some_check')))).toMatchObject({
      action: 'row_mode',
      category: 'row_constraint',
      code: '23514',
      constraint: 'some_check',
    });
    expect(classifyFailure(new RowConstraintError('transitions', pgError('23505')))).toMatchObject({ action: 'row_mode' });
    // Not wrapped by a row step (e.g. raised by the counter UPDATE): job-level retry.
    expect(classifyFailure(pgError('23514', 'bulk_jobs_counts_within_total_check'))).toMatchObject({
      action: 'retry_job',
      category: 'unknown',
    });
  });

  it('23503 is job-fatal only on the destination stage’s own FK in the step that writes it', () => {
    const destination = { cas: 'opportunities_workspace_id_stage_id_fkey', transitions: 'stage_transitions_workspace_id_to_stage_id_fkey' };
    expect(classifyFailure(new RowConstraintError('cas', pgError('23503', destination.cas)))).toMatchObject({
      action: 'fail_job',
      category: 'invalid_destination',
    });
    expect(classifyFailure(new RowConstraintError('transitions', pgError('23503', destination.transitions)))).toMatchObject({
      action: 'fail_job',
    });
    // Any other FK is a row error, even in the same step.
    expect(
      classifyFailure(new RowConstraintError('transitions', pgError('23503', 'stage_transitions_workspace_id_from_stage_id_fkey'))),
    ).toMatchObject({ action: 'row_mode' });
    // The destination FK name from the other step does not count.
    expect(classifyFailure(new RowConstraintError('cas', pgError('23503', destination.transitions)))).toMatchObject({
      action: 'row_mode',
    });
  });

  it('a wrapped row error keeps the PostgreSQL code, constraint and cause', () => {
    const cause = pgError('23514', 'c');
    const wrapped = new RowConstraintError('cas', cause);
    expect(wrapped).toMatchObject({ code: '23514', constraint: 'c', step: 'cas', message: cause.message });
    expect(wrapped.cause).toBe(cause);
  });
});

describe('retry policy', () => {
  it('MAX_ATTEMPTS = 8; exhausted once attempts exceed it; 2 in-process retries', () => {
    expect(MAX_ATTEMPTS).toBe(8);
    expect(TRANSACTION_RETRIES).toBe(2);
    expect(isExhausted(0)).toBe(false);
    expect(isExhausted(8)).toBe(false);
    expect(isExhausted(9)).toBe(true);
  });

  it('in-process retry jitter is uniform in [20, 200] ms', () => {
    expect(transactionRetryDelayMs(() => 0)).toBe(20);
    expect(transactionRetryDelayMs(() => 0.5)).toBe(110);
    expect(transactionRetryDelayMs(() => 0.999999)).toBe(200);
    for (let i = 0; i < 1000; i++) {
      const delay = transactionRetryDelayMs();
      expect(delay).toBeGreaterThanOrEqual(20);
      expect(delay).toBeLessThanOrEqual(200);
    }
  });

  it('job retry: full jitter over min(300s, 1s × 2^(attempt−1)), floor 250 ms', () => {
    const top = () => 0.999999999;
    expect([1, 2, 3, 4, 5, 6, 7, 8, 9, 10].map((a) => jobRetryDelayMs(a, top))).toEqual([
      999, 1_999, 3_999, 7_999, 15_999, 31_999, 63_999, 127_999, 255_999, 299_999,
    ]);
    expect(jobRetryDelayMs(20, top)).toBe(299_999); // capped at 300s
    expect(jobRetryDelayMs(8, () => 0.5)).toBe(64_000);
    expect(jobRetryDelayMs(1, () => 0)).toBe(250); // the floor
    expect(jobRetryDelayMs(3, () => 0.01)).toBe(250); // 40 ms raised to the floor
  });

  describe('slice chunk size after a timeout (durable through last_error)', () => {
    it('halves the size that timed out, for 55P03 and 57014 only', () => {
      expect(sliceChunkSize(500, { code: '55P03', chunk_size: 500 })).toBe(250);
      expect(sliceChunkSize(500, { code: '57014', chunk_size: 250 })).toBe(125);
      expect(sliceChunkSize(500, { code: '40P01', chunk_size: 250 })).toBe(500);
      expect(sliceChunkSize(500, { code: null, chunk_size: 250 })).toBe(500);
      expect(sliceChunkSize(500, null)).toBe(500);
    });

    it('repeated timeouts reduce it 500 → 250 → 125 → 62 → 50 and no further', () => {
      const sizes = [500];
      for (let i = 0; i < 5; i++) sizes.push(sliceChunkSize(500, { code: '55P03', chunk_size: sizes.at(-1) }));
      expect(sizes).toEqual([500, 250, 125, 62, 50, 50]);
      expect(MIN_CHUNK_SIZE).toBe(50);
    });

    it('never exceeds the configured size, and a configured size below the floor stays as is', () => {
      expect(sliceChunkSize(100, { code: '55P03', chunk_size: 500 })).toBe(100);
      expect(sliceChunkSize(20, { code: '55P03', chunk_size: 20 })).toBe(20);
    });

    it('an error recorded without a usable size halves the configured size', () => {
      expect(sliceChunkSize(500, { code: '55P03' })).toBe(250);
      expect(sliceChunkSize(500, { code: '55P03', chunk_size: 'big' })).toBe(250);
      expect(sliceChunkSize(500, { code: '55P03', chunk_size: 0 })).toBe(250);
    });
  });
});
