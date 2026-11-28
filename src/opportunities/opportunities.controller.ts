import { Body, Controller, Get, HttpCode, Param, Post, Query, UseGuards } from '@nestjs/common';
import { parsePathId } from '../api/validation';
import { WorkspaceGuard, WorkspaceId } from '../workspaces/workspace.guard';
import { type Opportunity } from './opportunities.repository';
import { parseCreateOpportunity, parseMoveOpportunity, parseStagePageQuery } from './opportunities.requests';
import { type MoveResult, OpportunitiesService, type StagePage } from './opportunities.service';

/** HTTP only: parse, delegate, return. Domain rules and transactions live in the service. */
@Controller('opportunities')
@UseGuards(WorkspaceGuard)
export class OpportunitiesController {
  constructor(private readonly opportunities: OpportunitiesService) {}

  @Post()
  @HttpCode(201)
  create(@WorkspaceId() workspaceId: number, @Body() body: unknown): Promise<Opportunity> {
    return this.opportunities.create(workspaceId, parseCreateOpportunity(body));
  }

  @Post(':id/move')
  @HttpCode(200)
  move(
    @WorkspaceId() workspaceId: number,
    @Param('id') id: string,
    @Body() body: unknown,
  ): Promise<MoveResult> {
    const opportunityId = parsePathId(id, 'id');
    const { to_stage_id } = parseMoveOpportunity(body);
    return this.opportunities.move(workspaceId, opportunityId, to_stage_id);
  }
}

@Controller('stages')
@UseGuards(WorkspaceGuard)
export class StageOpportunitiesController {
  constructor(private readonly opportunities: OpportunitiesService) {}

  @Get(':stage_id/opportunities')
  list(
    @WorkspaceId() workspaceId: number,
    @Param('stage_id') stageId: string,
    @Query() query: Record<string, unknown>,
  ): Promise<StagePage> {
    return this.opportunities.listStage(workspaceId, parsePathId(stageId, 'stage_id'), parseStagePageQuery(query));
  }
}
