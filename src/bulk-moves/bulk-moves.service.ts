import { Inject, Injectable } from '@nestjs/common';
import { type Pool, type PoolClient } from 'pg';
import { ApiError, Errors } from '../api/errors';
import { APP_CONFIG, LOGGER } from '../common/core.module';
import { type JsonLogger, serializeError } from '../common/logger';
import { type AppConfig } from '../config/config';
import { guardCheckedOutClient, isPgError } from '../database/database';
import {
  existingStageIds,
  finalizeJob,
  findJobByKey,
  insertJob,
  type JobHandle,
  materializeItems,
  MAX_TARGETS,
} from './bulk-moves.repository';
import { type BulkMoveRequest, canonicalRequest } from './bulk-moves.requests';
import { canonicalJson, requestHash } from './canonical';

export const SUBMISSION_POOL = Symbol('SUBMISSION_POOL');

/** Waiting longer than lock_timeout on a row or on a concurrent same-key insert. */
const LOCK_NOT_AVAILABLE = '55P03';
/** statement_timeout (or a cancel) aborted a statement. */
const QUERY_CANCELED = '57014';

export interface SubmissionResult {
  job: JobHandle;
  /** True when the key already had a job with the same request hash (Idempotent-Replayed). */
  replayed: boolean;
}

type Phase = 'before_commit' | 'commit' | 'committed';

/**
 * POST /bulk-moves (Section 5). One READ COMMITTED transaction on the submission pool:
 * job row + idempotency claim, INSERT ... SELECT of the target set, cap check, finalize, COMMIT.
 * The caller gets 202 only after COMMIT returns, so an accepted job always has its complete,
 * durable target set. Nothing about the job lives in process memory.
 */
@Injectable()
export class BulkMovesService {
  constructor(
    @Inject(SUBMISSION_POOL) private readonly pool: Pool,
    @Inject(APP_CONFIG) private readonly config: AppConfig,
    @Inject(LOGGER) private readonly logger: JsonLogger,
  ) {}

  async submit(workspaceId: number, idempotencyKey: string, request: BulkMoveRequest): Promise<SubmissionResult> {
    const canonical = canonicalRequest(request);
    const hash = requestHash(canonical);

    const client = await this.acquire();
    const unguard = guardCheckedOutClient(client);
    let phase: Phase = 'before_commit';
    let broken: Error | undefined;
    try {
      await client.query('BEGIN');
      // Transaction-local; set_config takes the configured value as a parameter.
      await client.query(
        "SELECT set_config('statement_timeout', $1, true), set_config('lock_timeout', '2s', true)",
        [String(this.config.submission.statementTimeoutMs)],
      );

      await this.assertStagesInWorkspace(client, workspaceId, request);

      const jobId = await insertJob(client, {
        workspaceId,
        key: idempotencyKey,
        hash,
        // Stored for audit and display in its canonical form; execution uses the items.
        filtersJson: canonicalJson(canonical.filters),
        destinationStageId: request.destination_stage_id,
      });

      if (jobId === null) {
        // Duplicate key. End this transaction, then re-read with a fresh statement snapshot,
        // which sees the winner's committed row (Section 7).
        await client.query('ROLLBACK');
        const existing = await findJobByKey(client, workspaceId, idempotencyKey);
        if (!existing) throw new Error('idempotency key conflicted but no job row is visible');
        if (!existing.request_hash.equals(hash)) throw Errors.idempotencyKeyReused();
        return { job: withoutHash(existing), replayed: true };
      }

      const total = await materializeItems(
        client,
        jobId,
        workspaceId,
        request.destination_stage_id,
        request.filters,
      );
      if (total > MAX_TARGETS) {
        await client.query('ROLLBACK'); // job and items vanish together; the key stays unused
        throw Errors.tooManyTargets(MAX_TARGETS);
      }
      const job = await finalizeJob(client, jobId, total);

      phase = 'commit';
      await client.query('COMMIT');
      phase = 'committed';

      if (job.status === 'queued') await this.notify(client, job.id);
      return { job, replayed: false };
    } catch (err) {
      if (phase === 'before_commit') {
        await client.query('ROLLBACK').catch((rollbackErr: unknown) => {
          broken = asError(rollbackErr);
        });
      } else if (phase === 'commit' && isConnectionFailure(err)) {
        broken = asError(err);
      }
      throw this.classify(err, phase);
    } finally {
      unguard();
      client.release(broken);
    }
  }

  /** A bounded wait for a submission connection; exhaustion is a retryable 503. */
  private async acquire(): Promise<PoolClient> {
    try {
      return await this.pool.connect();
    } catch (err) {
      if (err instanceof Error && /timeout exceeded when trying to connect/i.test(err.message)) {
        throw Errors.submissionTimeout('not_committed');
      }
      throw err;
    }
  }

  /** 422 for a destination or source-stage filter outside the workspace (destination first). */
  private async assertStagesInWorkspace(client: PoolClient, workspaceId: number, request: BulkMoveRequest): Promise<void> {
    const wanted = [request.destination_stage_id, ...(request.filters.stage_ids ?? [])];
    const found = await existingStageIds(client, workspaceId, wanted);
    if (!found.has(request.destination_stage_id)) throw Errors.invalidDestination();
    if ((request.filters.stage_ids ?? []).some((id) => !found.has(id))) throw Errors.invalidStageFilter();
  }

  /** Wake-up hint for workers, after COMMIT. Losing it costs one poll interval, never correctness. */
  private async notify(client: PoolClient, jobId: number): Promise<void> {
    try {
      await client.query("SELECT pg_notify('bulk_jobs', $1)", [String(jobId)]);
    } catch (err) {
      this.logger.info('bulk_jobs notify failed (workers will poll)', { jobId, err: serializeError(err) }, 'BulkMoves');
    }
  }

  private classify(err: unknown, phase: Phase): unknown {
    if (err instanceof ApiError) return err;
    if (phase === 'commit' && isConnectionFailure(err)) {
      // The COMMIT may or may not have reached the server. Do not claim either outcome.
      this.logger.info('submission outcome unknown', { err: serializeError(err) }, 'BulkMoves');
      return Errors.submissionTimeout('unknown');
    }
    if (isPgError(err, QUERY_CANCELED) || isPgError(err, LOCK_NOT_AVAILABLE)) {
      // The server aborted the transaction before COMMIT: nothing was written.
      return Errors.submissionTimeout('not_committed');
    }
    return err;
  }
}

/** No SQLSTATE from the server, or the server is terminating the session (class 08, 57P0x). */
function isConnectionFailure(err: unknown): boolean {
  const code = (err as { code?: unknown } | null)?.code;
  if (typeof code !== 'string' || !/^[0-9A-Z]{5}$/.test(code)) return true; // e.g. ECONNRESET
  return code.startsWith('08') || /^57P0[1-3]$/.test(code);
}

function asError(err: unknown): Error {
  return err instanceof Error ? err : new Error(String(err));
}

function withoutHash(job: JobHandle & { request_hash: Buffer }): JobHandle {
  return { id: job.id, status: job.status, total_count: job.total_count, created_at: job.created_at };
}
