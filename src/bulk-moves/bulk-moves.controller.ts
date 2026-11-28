import { Body, Controller, Headers, HttpCode, Post, Res, UseGuards } from '@nestjs/common';
import { WorkspaceGuard, WorkspaceId } from '../workspaces/workspace.guard';
import { type JobHandle } from './bulk-moves.repository';
import { parseBulkMoveRequest, parseIdempotencyKey } from './bulk-moves.requests';
import { BulkMovesService } from './bulk-moves.service';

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
  constructor(private readonly bulkMoves: BulkMovesService) {}

  /**
   * 202 only after the submission transaction committed (or, for a replay, the job's current
   * state with Idempotent-Replayed: true). The links name endpoints that arrive in M7.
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
}
