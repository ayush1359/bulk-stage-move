import { Module } from '@nestjs/common';
import { WorkspaceGuard } from '../workspaces/workspace.guard';
import { OpportunitiesController, StageOpportunitiesController } from './opportunities.controller';
import { OpportunitiesService } from './opportunities.service';

@Module({
  controllers: [OpportunitiesController, StageOpportunitiesController],
  providers: [OpportunitiesService, WorkspaceGuard],
})
export class OpportunitiesModule {}
