import { Body, Controller, Get, Headers, HttpCode, Param, Post, Query, Res, UseGuards } from '@nestjs/common';
import { parsePathId } from '../api/validation';
import { WorkspaceGuard, WorkspaceId } from '../workspaces/workspace.guard';
import { type JobHandle } from './bulk-moves.repository';
import { parseBulkMoveRequest, parseIdempotencyKey, parseItemsQuery } from './bulk-moves.requests';
import { BulkMovesService } from './bulk-moves.service';
import { type ItemsPage, JobProgressService, type ProgressResponse } from './job-progress.service';

export interface JobHandleResponse {
  job_id: number;
  status: JobHandle['status'];
  total_count: number;
  created_at: Date;
  links: { self: string; items: string };
}

@Controller('bulk-moves')
@UseGuards(WorkspaceGuard)
export class BulkMovesController {
  constructor(
    private readonly bulkMoves: BulkMovesService,
    private readonly jobs: JobProgressService,
  ) {}

  /**
   * 202 only after the submission transaction committed (or, for a replay, the job's current
   * state with Idempotent-Replayed: true).
   */
  @Post()
  @HttpCode(202)
  async submit(
    @WorkspaceId() workspaceId: number,
    @Headers('idempotency-key') rawKey: string | undefined,
    @Body() body: unknown,
    @Res({ passthrough: true }) res: { setHeader(name: string, value: string): unknown },
  ): Promise<JobHandleResponse> {
    const key = parseIdempotencyKey(rawKey);
    const request = parseBulkMoveRequest(body);
    const { job, replayed } = await this.bulkMoves.submit(workspaceId, key, request);
    if (replayed) res.setHeader('Idempotent-Replayed', 'true');
    return {
      job_id: job.id,
      status: job.status,
      total_count: job.total_count,
      created_at: job.created_at,
      links: { self: `/bulk-moves/${job.id}`, items: `/bulk-moves/${job.id}/items` },
    };
  }

  /** Progress and derived health, from committed state only (Sections 4 and 9). */
  @Get(':job_id')
  progress(@WorkspaceId() workspaceId: number, @Param('job_id') jobId: string): Promise<ProgressResponse> {
    return this.jobs.progress(workspaceId, parsePathId(jobId, 'job_id'));
  }

  /** Item outcomes, one keyset page at a time in seq order. */
  @Get(':job_id/items')
  items(
    @WorkspaceId() workspaceId: number,
    @Param('job_id') jobId: string,
    @Query() query: Record<string, unknown>,
  ): Promise<ItemsPage> {
    return this.jobs.items(workspaceId, parsePathId(jobId, 'job_id'), parseItemsQuery(query));
  }
}
