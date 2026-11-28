import { Inject, Injectable } from '@nestjs/common';
import { type Pool } from 'pg';
import { Errors } from '../api/errors';
import { PG_POOL } from '../common/core.module';
import { isPgError, withTransaction } from '../database/database';
import { stageExists } from '../stages/stages.repository';
import {
  insertManualTransition,
  insertOpportunity,
  listStagePage,
  lockOpportunity,
  type NewOpportunity,
  type Opportunity,
  type Transition,
  updateOpportunityStage,
} from './opportunities.repository';

/** SQLSTATE 55P03: lock_timeout expired while waiting for a row lock. */
const LOCK_NOT_AVAILABLE = '55P03';

export interface MoveResult {
  opportunity: Opportunity;
  transition: Transition | null;
}

export interface StagePage {
  data: Opportunity[];
  next_cursor: number | null;
}

@Injectable()
export class OpportunitiesService {
  constructor(@Inject(PG_POOL) private readonly pool: Pool) {}

  async create(workspaceId: number, input: NewOpportunity): Promise<Opportunity> {
    const created = await insertOpportunity(this.pool, workspaceId, input);
    if (!created) throw Errors.invalidStage();
    return created;
  }

  /**
   * The manual move transaction (Section 8). The row lock makes the read of stage and version
   * and the write one atomic step; the version bump is what makes a concurrent bulk job skip
   * this deal ("manual edits win", I7). Waiting for a lock held by a bulk chunk is bounded by
   * lock_timeout (Section 10); on expiry nothing was written and the client gets 503 busy_retry.
   */
  async move(workspaceId: number, opportunityId: number, toStageId: number): Promise<MoveResult> {
    try {
      return await withTransaction(this.pool, async (tx) => {
        await tx.query("SET LOCAL lock_timeout = '2s'");
        const current = await lockOpportunity(tx, workspaceId, opportunityId);
        if (!current) throw Errors.opportunityNotFound();
        if (!(await stageExists(tx, workspaceId, toStageId))) throw Errors.invalidStage();

        // Already there: no version bump, no updated_at change, no transition.
        if (current.stage_id === toStageId) return { opportunity: current, transition: null };

        const opportunity = await updateOpportunityStage(tx, workspaceId, opportunityId, toStageId);
        const transition = await insertManualTransition(
          tx,
          workspaceId,
          opportunityId,
          current.stage_id,
          toStageId,
        );
        return { opportunity, transition };
      });
    } catch (err) {
      if (isPgError(err, LOCK_NOT_AVAILABLE)) throw Errors.busyRetry();
      throw err;
    }
  }

  async listStage(
    workspaceId: number,
    stageId: number,
    page: { limit: number; afterId: number },
  ): Promise<StagePage> {
    if (!(await stageExists(this.pool, workspaceId, stageId))) throw Errors.stageNotFound();
    // One extra row tells whether another page exists without a count query.
    const rows = await listStagePage(this.pool, workspaceId, stageId, page.afterId, page.limit + 1);
    const data = rows.slice(0, page.limit);
    const hasMore = rows.length > page.limit;
    return { data, next_cursor: hasMore ? (data.at(-1)?.id ?? null) : null };
  }
}
